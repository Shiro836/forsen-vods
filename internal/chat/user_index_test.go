package chat

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/storage"
)

type fakeUserIndexStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	order   []string
}

func newFakeUserIndexStore() *fakeUserIndexStore {
	return &fakeUserIndexStore{objects: make(map[string][]byte)}
}

func (f *fakeUserIndexStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp, nil
}

func (f *fakeUserIndexStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	f.objects[key] = cp
	f.order = append(f.order, key)
	return nil
}

func (f *fakeUserIndexStore) Exists(_ context.Context, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[key]
	return ok, nil
}

func (f *fakeUserIndexStore) DeleteObject(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, key)
	return nil
}

func TestBuildUserIndex_KeyedByUserIDAcrossRenames(t *testing.T) {
	msgs := []Message{
		{ID: "m3", OffsetMS: 30_000, UserID: "42", User: "OldName", Text: "third"},
		{ID: "m1", OffsetMS: 10_000, UserID: "42", User: "NewName", Text: "first"},
		{ID: "m2", OffsetMS: 20_000, UserID: "99", User: "NewName", Text: "different user same name"},
		{ID: "m4", OffsetMS: 25_000, UserID: "", User: "anon", Text: "no uid ignored"},
		{ID: "m5", OffsetMS: 40_000, UserID: " 42 ", User: "日本語", Text: "fourth"},
	}

	idxGzip, datBytes, userCount, msgCount, err := BuildUserIndexFromMessages(msgs)
	if err != nil {
		t.Fatalf("BuildUserIndexFromMessages: %v", err)
	}
	if userCount != 2 || msgCount != 4 {
		t.Fatalf("got userCount=%d msgCount=%d, want 2, 4", userCount, msgCount)
	}

	idx, err := DecodeUserIndexGzip(idxGzip)
	if err != nil {
		t.Fatalf("DecodeUserIndexGzip: %v", err)
	}
	if idx.Version != UserIndexVersion {
		t.Fatalf("index version = %d, want %d", idx.Version, UserIndexVersion)
	}

	if got := idx.LookupCount("42"); got != 3 {
		t.Fatalf("LookupCount(42) = %d, want 3", got)
	}
	if got := idx.LookupCount("99"); got != 1 {
		t.Fatalf("LookupCount(99) = %d, want 1", got)
	}

	e, ok := idx.Lookup("42")
	if !ok {
		t.Fatalf("Lookup(42) = false, want true")
	}
	if e.Offset < 0 || e.Offset+e.Length > int64(len(datBytes)) {
		t.Fatalf("entry range [%d, %d) out of bounds for dat len %d", e.Offset, e.Offset+e.Length, len(datBytes))
	}

	decoded, err := DecodeUserMessagesGzip(datBytes[e.Offset : e.Offset+e.Length])
	if err != nil {
		t.Fatalf("DecodeUserMessagesGzip: %v", err)
	}
	if len(decoded) != 3 || decoded[0].ID != "m1" || decoded[1].ID != "m3" || decoded[2].ID != "m5" {
		t.Fatalf("decoded order = %+v, want [m1, m3, m5]", decoded)
	}
}

func TestBuildUserIndexFromChunks_UploadsDatBeforeIdx(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	st := newFakeUserIndexStore()

	c0, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      DefaultBucketMS,
		Messages: []Message{
			{ID: "a1", OffsetMS: 1000, UserID: "1001", User: "Alice", Text: "hi"},
			{ID: "b1", OffsetMS: 2000, UserID: "2002", User: "Bob", Text: "yo"},
		},
	})
	if err != nil {
		t.Fatalf("EncodeChunkGzip c0: %v", err)
	}
	c2, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 2,
		StartMS:    2 * DefaultBucketMS,
		EndMS:      3 * DefaultBucketMS,
		Messages: []Message{
			{ID: "a2", OffsetMS: 2*DefaultBucketMS + 500, UserID: "1001", User: "AliceRenamed", Text: "back"},
		},
	})
	if err != nil {
		t.Fatalf("EncodeChunkGzip c2: %v", err)
	}
	st.objects[ChunkKey(archiveID, 0)] = c0
	st.objects[ChunkKey(archiveID, 2)] = c2

	userCount, msgCount, err := BuildUserIndexFromChunks(ctx, st, archiveID, 3)
	if err != nil {
		t.Fatalf("BuildUserIndexFromChunks: %v", err)
	}
	if userCount != 2 || msgCount != 3 {
		t.Fatalf("got userCount=%d msgCount=%d, want 2, 3", userCount, msgCount)
	}
	if len(st.order) != 2 || st.order[0] != UserDataKey(archiveID) || st.order[1] != UserIndexKey(archiveID) {
		t.Fatalf("upload order = %v, want [%s, %s]", st.order, UserDataKey(archiveID), UserIndexKey(archiveID))
	}

	idx, err := DecodeUserIndexGzip(st.objects[UserIndexKey(archiveID)])
	if err != nil {
		t.Fatalf("DecodeUserIndexGzip: %v", err)
	}
	if got := idx.LookupCount("1001"); got != 2 {
		t.Fatalf("uid 1001 count = %d, want 2", got)
	}
}

func TestBackfillUserIDsAndBuildIndex_StampsChunksAndPreservesOffsets(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	st := newFakeUserIndexStore()

	c0, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      DefaultBucketMS,
		Messages: []Message{
			{ID: "msg-1", OffsetMS: 12_345, User: "OldNick", Text: "hello"},
			{ID: "", OffsetMS: 23_456, User: "Shiro836", Text: "fallback by day user map"},
		},
	})
	if err != nil {
		t.Fatalf("EncodeChunkGzip: %v", err)
	}
	st.objects[ChunkKey(archiveID, 0)] = c0

	dayMap := &JustLogDayUserIDs{
		ByMsgID: map[string]string{"msg-1": "777"},
		ByUser:  map[string]string{"shiro836": "888"},
	}

	res, err := BackfillUserIDsAndBuildIndex(ctx, st, archiveID, 1, []*JustLogDayUserIDs{dayMap})
	if err != nil {
		t.Fatalf("BackfillUserIDsAndBuildIndex: %v", err)
	}
	if res.ChunksRewritten != 1 || res.StampedUIDs != 2 || res.MissingUIDs != 0 || res.IndexedUsers != 2 {
		t.Fatalf("unexpected backfill result: %+v", res)
	}

	// Verify chunk was updated with uid while preserving exact OffsetMS.
	rewritten, err := DecodeChunkGzip(st.objects[ChunkKey(archiveID, 0)])
	if err != nil {
		t.Fatalf("decode rewritten chunk: %v", err)
	}
	if rewritten.Messages[0].UserID != "777" || rewritten.Messages[0].OffsetMS != 12_345 {
		t.Fatalf("msg 0 = %+v, want uid=777 OffsetMS=12345", rewritten.Messages[0])
	}
	if rewritten.Messages[1].UserID != "888" || rewritten.Messages[1].OffsetMS != 23_456 {
		t.Fatalf("msg 1 = %+v, want uid=888 OffsetMS=23456", rewritten.Messages[1])
	}

	idx, err := DecodeUserIndexGzip(st.objects[UserIndexKey(archiveID)])
	if err != nil {
		t.Fatalf("DecodeUserIndexGzip: %v", err)
	}
	if idx.LookupCount("777") != 1 || idx.LookupCount("888") != 1 {
		t.Fatalf("index counts: 777=%d 888=%d, want 1, 1", idx.LookupCount("777"), idx.LookupCount("888"))
	}
}

type fixedOffsetClock int64

func (c fixedOffsetClock) CurrentOffsetMS() int64 { return int64(c) }

func TestLiveRecorder_UserMessagesResumeAndSeal(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	st := newFakeUserIndexStore()

	c0, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      DefaultBucketMS,
		Messages: []Message{
			{ID: "p1", OffsetMS: 5_000, UserID: "42", User: "Shiro836", Text: "earlier"},
			{ID: "o1", OffsetMS: 6_000, UserID: "99", User: "other", Text: "noise"},
		},
	})
	if err != nil {
		t.Fatalf("encode c0: %v", err)
	}
	c1, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 1,
		StartMS:    DefaultBucketMS,
		EndMS:      2 * DefaultBucketMS,
		Messages: []Message{
			{ID: "p2", OffsetMS: DefaultBucketMS + 2_000, UserID: "42", User: "Shiro836", Text: "active before restart"},
		},
	})
	if err != nil {
		t.Fatalf("encode c1: %v", err)
	}
	st.objects[ChunkKey(archiveID, 0)] = c0
	st.objects[ChunkKey(archiveID, 1)] = c1

	rec, err := NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:    archiveID,
		ChannelLogin: "forsen",
		Clock:        fixedOffsetClock(DefaultBucketMS + 10_000),
	})
	if err != nil {
		t.Fatalf("NewLiveRecorder: %v", err)
	}
	rec.store = st

	priorChunks := rec.resumeExistingState(ctx)
	if priorChunks != 1 {
		t.Fatalf("resumeExistingState priorChunks = %d, want 1", priorChunks)
	}
	rec.recordMessage(ctx, Message{ID: "p3", OffsetMS: DefaultBucketMS + 15_000, UserID: "42", User: "Shiro836", Text: "after restart"})
	rec.backfillResumedUserMsgs(ctx, priorChunks)

	if got := rec.UserMessageCount("42"); got != 3 {
		t.Fatalf("UserMessageCount = %d, want 3", got)
	}
	msgs := rec.UserMessages("42")
	if len(msgs) != 3 || msgs[0].ID != "p1" || msgs[1].ID != "p2" || msgs[2].ID != "p3" {
		t.Fatalf("UserMessages = %+v, want [p1, p2, p3]", msgs)
	}

	if err := rec.sealFinal(ctx); err != nil {
		t.Fatalf("sealFinal: %v", err)
	}

	idxBytes, err := st.GetBytes(ctx, UserIndexKey(archiveID))
	if err != nil {
		t.Fatalf("missing users.idx.gz after sealFinal: %v", err)
	}
	datBytes, err := st.GetBytes(ctx, UserDataKey(archiveID))
	if err != nil {
		t.Fatalf("missing users.dat after sealFinal: %v", err)
	}
	idx, err := DecodeUserIndexGzip(idxBytes)
	if err != nil {
		t.Fatalf("DecodeUserIndexGzip: %v", err)
	}
	entry, ok := idx.Lookup("42")
	if !ok || entry.Count != 3 {
		t.Fatalf("sealed index entry = %+v (ok=%v), want count 3", entry, ok)
	}
	decoded, err := DecodeUserMessagesGzip(datBytes[entry.Offset : entry.Offset+entry.Length])
	if err != nil {
		t.Fatalf("DecodeUserMessagesGzip: %v", err)
	}
	if len(decoded) != 3 || decoded[0].ID != "p1" || decoded[2].ID != "p3" {
		t.Fatalf("sealed decoded messages = %+v, want [p1, p2, p3]", decoded)
	}
}

func TestMergeChatGaps_WritesUserIndexByUserID(t *testing.T) {
	ctx := context.Background()
	archiveID := uuid.New()
	st := newFakeUserIndexStore()

	c0, err := EncodeChunkGzip(Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      DefaultBucketMS,
		Messages: []Message{
			{ID: "m1", OffsetMS: 1_000, UserID: "555", User: "TestUser", Text: "shifted"},
		},
	})
	if err != nil {
		t.Fatalf("encode c0: %v", err)
	}
	st.objects[ChunkKey(archiveID, 0)] = c0

	_, err = MergeChatGaps(ctx, MergeChatGapsParams{
		ArchiveID:          archiveID,
		ExistingChunkCount: 1,
		PrefixShiftMS:      20_000,
		Store:              st,
	})
	if err != nil {
		t.Fatalf("MergeChatGaps: %v", err)
	}

	idxBytes, err := st.GetBytes(ctx, UserIndexKey(archiveID))
	if err != nil {
		t.Fatalf("missing users.idx.gz after MergeChatGaps: %v", err)
	}
	datBytes, err := st.GetBytes(ctx, UserDataKey(archiveID))
	if err != nil {
		t.Fatalf("missing users.dat after MergeChatGaps: %v", err)
	}
	idx, err := DecodeUserIndexGzip(idxBytes)
	if err != nil {
		t.Fatalf("DecodeUserIndexGzip: %v", err)
	}
	entry, ok := idx.Lookup("555")
	if !ok || entry.Count != 1 {
		t.Fatalf("merged entry = %+v (ok=%v), want count 1", entry, ok)
	}
	decoded, err := DecodeUserMessagesGzip(datBytes[entry.Offset : entry.Offset+entry.Length])
	if err != nil {
		t.Fatalf("DecodeUserMessagesGzip: %v", err)
	}
	if len(decoded) != 1 || decoded[0].OffsetMS != 21_000 {
		t.Fatalf("decoded = %+v, want OffsetMS=21000", decoded)
	}
}
