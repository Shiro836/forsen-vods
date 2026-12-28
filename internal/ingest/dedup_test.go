package ingest

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

func strPtr(s string) *string { return &s }

func TestEstimateBroadcastDurationMS_AdTruncatedGuard(t *testing.T) {
	// Archive.org ffprobe returning 26.23s on a 17.6 GB file (pre-roll ad slate).
	got := EstimateBroadcastDurationMS(26_230, 17_600_000_000)
	if got < 5*3_600_000 || got > 7*3_600_000 {
		t.Fatalf("EstimateBroadcastDurationMS(26.23s, 17.6GB) = %dms (~%.2fh), want ~6h", got, float64(got)/3_600_000)
	}

	// Genuine short clip/fragment (26.23s, 25 MB) must keep its real duration.
	if short := EstimateBroadcastDurationMS(26_230, 25*1024*1024); short != 26_230 {
		t.Fatalf("EstimateBroadcastDurationMS(26.23s, 25MB) = %d, want 26230", short)
	}

	// Missing duration (0) estimates from sizeBytes (~1.96 GB -> ~40m).
	part1 := EstimateBroadcastDurationMS(0, 1_960_000_000)
	if part1 < 35*60_000 || part1 > 46*60_000 {
		t.Fatalf("EstimateBroadcastDurationMS(0, 1.96GB) = %dms (~%.1fm), want ~40m", part1, float64(part1)/60_000)
	}

	// Huge file caps at 12 hours.
	if capped := EstimateBroadcastDurationMS(0, 100*1024*1024*1024); capped != maxEstimatedBroadcastDurMS {
		t.Fatalf("EstimateBroadcastDurationMS(0, 100GiB) = %d, want 12h cap (%d)", capped, maxEstimatedBroadcastDurMS)
	}

	// Stale full-VOD duration stamped onto a partial split file (e.g. Jan 12 Part 1: 345.7m on 1.96 GiB).
	jan12Inflated := EstimateBroadcastDurationMS(int64(345.7*60_000), 1_960_000_000)
	if jan12Inflated < 35*60_000 || jan12Inflated > 46*60_000 {
		t.Fatalf("EstimateBroadcastDurationMS(345.7m, 1.96GB) = %dms (~%.1fm), want ~40m", jan12Inflated, float64(jan12Inflated)/60_000)
	}
	// Legitimate lower-bitrate 1080p stream (~4.5 Mbps ≈ 550 KiB/s -> ~70% of 790 KiB/s) must keep real duration.
	lowBitrateDur := int64(4 * 3_600_000)
	lowBitrateSize := int64(4 * 3600 * 550 * 1024)
	if got := EstimateBroadcastDurationMS(lowBitrateDur, lowBitrateSize); got != lowBitrateDur {
		t.Fatalf("EstimateBroadcastDurationMS(4h, ~4.5Mbps) = %dms, want exact %dms", got, lowBitrateDur)
	}
}

func TestShouldAcceptEnrichedDuration_ProtectsPartialSplitFiles(t *testing.T) {
	fullVODMS := int64(345.7 * 60_000) // ~5h45m

	// Jan 12 Part 1: 1.96 GB (~40m) must NOT inherit the 345.7m full VOD duration from chat.json.
	if ShouldAcceptEnrichedDuration(0, 1_960_000_000, fullVODMS) {
		t.Fatal("partial 1.96 GB split file should NOT accept 345.7m enriched duration")
	}

	// Full 16.5 GB file (~5h40m) with ad-truncated 26.23s SHOULD accept 345.7m enriched duration.
	if !ShouldAcceptEnrichedDuration(26_230, 16_500_000_000, fullVODMS) {
		t.Fatal("ad-truncated 16.5 GB file SHOULD accept 345.7m enriched duration")
	}

	// Existing real duration must not be overwritten.
	if ShouldAcceptEnrichedDuration(18_000_000, 15_000_000_000, fullVODMS) {
		t.Fatal("existing real duration should NOT be overwritten by enriched duration")
	}
}

func TestDedup_2026RealFailureCases(t *testing.T) {
	t.Run("Jan 6: main 15:00 recording + 14 tail fragments", func(t *testing.T) {
		base := time.Date(2026, 1, 6, 15, 0, 0, 0, time.UTC)
		entries := []db.VODCatalogEntry{
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan6_2026_15_00_00",
				CanonicalID: "archive_org_ts:Jan6_2026_15_00_00",
				TwitchVODID: "2662000001",
				StartedAt:   base,
				SizeBytes:   17_200_000_000, // ~5h54m
			},
		}
		for i := 1; i <= 14; i++ {
			entries = append(entries, db.VODCatalogEntry{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  fmt.Sprintf("Jan6_2026_tail_%02d", i),
				CanonicalID: fmt.Sprintf("archive_org_ts:Jan6_2026_tail_%02d", i),
				TwitchVODID: "2662000001",
				StartedAt:   base.Add(5*time.Hour + time.Duration(i*3)*time.Minute),
				DurationMS:  int64(90_000 + i*10_000),
				SizeBytes:   int64(80_000_000 + i*10_000_000), // < 500 MiB
			})
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, nil)
		if updates[0].Disposition != db.VODCatalogDispositionActive {
			t.Fatalf("main Jan 6 entry = %q, want active", updates[0].Disposition)
		}
		for i := 1; i < len(updates); i++ {
			if updates[i].Disposition != db.VODCatalogDispositionFragment {
				t.Errorf("Jan 6 tail fragment #%d = %q, want fragment", i, updates[i].Disposition)
			}
			if updates[i].GroupKey != updates[0].GroupKey {
				t.Errorf("Jan 6 tail fragment #%d group_key = %q, want %q", i, updates[i].GroupKey, updates[0].GroupKey)
			}
		}
	})

	t.Run("Jan 12: sequential split Part 1 (1.96G) + Part 2 (15.19G) both stay active even when Part 2 is archived", func(t *testing.T) {
		p1Start := time.Date(2026, 1, 12, 15, 1, 54, 0, time.UTC)
		p2Start := time.Date(2026, 1, 12, 15, 42, 28, 0, time.UTC)
		part2ArchID := uuid.New()

		entries := []db.VODCatalogEntry{
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan12_2026_15_01_54",
				CanonicalID: "archive_org_ts:Jan12_2026_15_01_54",
				TwitchVODID: "2667123456",
				StartedAt:   p1Start,
				SizeBytes:   1_960_000_000, // ~40m -> ends 15:42:16
			},
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan12_2026_15_42_28",
				CanonicalID: "archive_org_ts:Jan12_2026_15_42_28",
				TwitchVODID: "2667123456",
				StartedAt:   p2Start,
				SizeBytes:   15_190_000_000, // ~5h13m -> ends 20:55:28
			},
		}
		archives := []db.Archive{
			{
				ID:              part2ArchID,
				ExternalSource:  ArchiveOrgTSSourceName,
				ExternalID:      strPtr("archive_org_ts:Jan12_2026_15_42_28"),
				TwitchVODID:     strPtr("2667123456"),
				Status:          db.StatusReady,
				StartedAt:       p2Start,
				DurationMS:      18_780_000,
				SourceSizeBytes: 15_190_000_000,
			},
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, archives)
		if updates[0].Disposition != db.VODCatalogDispositionActive || updates[0].ArchiveID != nil {
			t.Fatalf("Jan 12 Part 1 = (disp=%q arch=%v), want (active, nil)", updates[0].Disposition, updates[0].ArchiveID)
		}
		if updates[1].Disposition != db.VODCatalogDispositionActive || updates[1].ArchiveID == nil || *updates[1].ArchiveID != part2ArchID {
			t.Fatalf("Jan 12 Part 2 = (disp=%q arch=%v), want (active, %s)", updates[1].Disposition, updates[1].ArchiveID, part2ArchID)
		}
		if updates[0].GroupKey != "vod:2667123456" || updates[1].GroupKey != "vod:2667123456" {
			t.Errorf("expected shared group_key vod:2667123456, got %q / %q", updates[0].GroupKey, updates[1].GroupKey)
		}

		// MatchCandidateToArchive must also NOT falsely match Part 1 to Part 2's archive!
		p1Cand := VODCandidate{
			SourceName:  ArchiveOrgTSSourceName,
			ExternalID:  "Jan12_2026_15_01_54",
			TwitchVODID: "2667123456",
			StartedAt:   p1Start,
			SizeBytes:   1_960_000_000,
		}
		if mArch, reason := DefaultBroadcastMatcher.MatchCandidateToArchive(p1Cand, archives, uuid.Nil); mArch != nil {
			t.Fatalf("MatchCandidateToArchive falsely matched Jan 12 Part 1 to Part 2 (%s: %s)", mArch.ID, reason)
		}
	})

	t.Run("Jan 15 & Jan 29: sequential same-source split parts both kept active", func(t *testing.T) {
		jan15P1 := time.Date(2026, 1, 15, 15, 0, 0, 0, time.UTC)
		jan15P2 := time.Date(2026, 1, 15, 16, 30, 0, 0, time.UTC)
		jan29P1 := time.Date(2026, 1, 29, 15, 0, 0, 0, time.UTC)
		jan29P2 := time.Date(2026, 1, 29, 16, 18, 0, 0, time.UTC) // 78m later

		entries := []db.VODCatalogEntry{
			{ID: uuid.New(), SourceName: ArchiveOrgTSSourceName, ExternalID: "Jan15_P1", TwitchVODID: "2670001", StartedAt: jan15P1, SizeBytes: 4_300_000_000},
			{ID: uuid.New(), SourceName: ArchiveOrgTSSourceName, ExternalID: "Jan15_P2", TwitchVODID: "2670001", StartedAt: jan15P2, SizeBytes: 12_500_000_000},
			{ID: uuid.New(), SourceName: ArchiveOrgTSSourceName, ExternalID: "Jan29_P1", TwitchVODID: "2683001", StartedAt: jan29P1, SizeBytes: 3_780_000_000},
			{ID: uuid.New(), SourceName: ArchiveOrgTSSourceName, ExternalID: "Jan29_P2", TwitchVODID: "2683001", StartedAt: jan29P2, SizeBytes: 13_200_000_000},
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, nil)
		for i, u := range updates {
			if u.Disposition != db.VODCatalogDispositionActive {
				t.Errorf("split entry %d (%s) = %q, want active", i, entries[i].ExternalID, u.Disposition)
			}
		}
	})

	t.Run("Feb 5: 3 distinct streams with different twitch_vod_id close in time", func(t *testing.T) {
		s1 := time.Date(2026, 2, 5, 15, 0, 0, 0, time.UTC)
		s2 := time.Date(2026, 2, 5, 15, 25, 0, 0, time.UTC) // only 25m later!
		s3 := time.Date(2026, 2, 5, 16, 15, 0, 0, time.UTC) // only 50m later!

		entries := []db.VODCatalogEntry{
			{ID: uuid.New(), SourceName: ArchiveOrgHLSSourceName, ExternalID: "feb5-1", TwitchVODID: "2689755692", StartedAt: s1, DurationMS: 20 * 60_000},
			{ID: uuid.New(), SourceName: ArchiveOrgHLSSourceName, ExternalID: "feb5-2", TwitchVODID: "2689780001", StartedAt: s2, DurationMS: 45 * 60_000},
			{ID: uuid.New(), SourceName: ArchiveOrgHLSSourceName, ExternalID: "feb5-3", TwitchVODID: "2689810002", StartedAt: s3, DurationMS: 4 * 3_600_000},
		}
		arch1 := db.Archive{
			ID:          uuid.New(),
			TwitchVODID: strPtr("2689755692"),
			Status:      db.StatusReady,
			StartedAt:   s1,
			DurationMS:  20 * 60_000,
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, []db.Archive{arch1})
		for i, u := range updates {
			if u.Disposition != db.VODCatalogDispositionActive {
				t.Errorf("Feb 5 stream %d = %q, want active", i, u.Disposition)
			}
		}
		if updates[0].ArchiveID == nil || *updates[0].ArchiveID != arch1.ID {
			t.Errorf("Feb 5 stream 1 should match arch1, got %v", updates[0].ArchiveID)
		}
		if updates[1].ArchiveID != nil || updates[2].ArchiveID != nil {
			t.Errorf("Feb 5 streams 2 & 3 must NOT match arch1: %v / %v", updates[1].ArchiveID, updates[2].ArchiveID)
		}
	})

	t.Run("Feb 19: 72m + 214m distinct broadcasts never collapsed", func(t *testing.T) {
		s1 := time.Date(2026, 2, 19, 15, 0, 0, 0, time.UTC)
		s2 := time.Date(2026, 2, 19, 16, 20, 0, 0, time.UTC) // 80m after s1 start (would have been killed by old ±90m!)

		// With distinct twitch_vod_ids:
		cands := []VODCandidate{
			{SourceName: ArchiveOrgHLSSourceName, ExternalID: "feb19-1", TwitchVODID: "2702009225", StartedAt: s1, DurationMS: 72 * 60_000},
			{SourceName: ArchiveOrgHLSSourceName, ExternalID: "feb19-2", TwitchVODID: "2702099999", StartedAt: s2, DurationMS: 214 * 60_000},
		}
		got := DefaultBroadcastMatcher.DeduplicateCandidates(cands, nil)
		if len(got) != 2 {
			t.Fatalf("Feb 19 with VOD IDs: got %d candidates, want 2", len(got))
		}

		// Even WITHOUT twitch_vod_ids, sequential non-overlapping intervals have 0% overlap -> both kept!
		candsNoID := []VODCandidate{
			{SourceName: ArchiveOrgTSSourceName, ExternalID: "feb19-ts-1", StartedAt: s1, DurationMS: 72 * 60_000},
			{SourceName: ArchiveOrgTSSourceName, ExternalID: "feb19-ts-2", StartedAt: s2, DurationMS: 214 * 60_000},
		}
		gotNoID := DefaultBroadcastMatcher.DeduplicateCandidates(candsNoID, nil)
		if len(gotNoID) != 2 {
			t.Fatalf("Feb 19 without VOD IDs: got %d candidates, want 2", len(gotNoID))
		}
	})

	t.Run("May 19: 23m + 335m distinct twitch_vod_id streams both kept", func(t *testing.T) {
		s1 := time.Date(2026, 5, 19, 15, 0, 0, 0, time.UTC)
		s2 := time.Date(2026, 5, 19, 15, 28, 0, 0, time.UTC) // 28m after s1 start

		entries := []db.VODCatalogEntry{
			{ID: uuid.New(), SourceName: ArchiveOrgHLSSourceName, ExternalID: "may19-1", TwitchVODID: "2775792393", StartedAt: s1, DurationMS: 23 * 60_000},
			{ID: uuid.New(), SourceName: ArchiveOrgHLSSourceName, ExternalID: "may19-2", TwitchVODID: "2775811111", StartedAt: s2, DurationMS: 335 * 60_000},
		}
		arch2 := db.Archive{
			ID:          uuid.New(),
			TwitchVODID: strPtr("2775811111"),
			Status:      db.StatusReady,
			StartedAt:   s2,
			DurationMS:  335 * 60_000,
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, []db.Archive{arch2})
		if updates[0].Disposition != db.VODCatalogDispositionActive || updates[0].ArchiveID != nil {
			t.Fatalf("May 19 23m stream = (disp=%q arch=%v), want (active, nil)", updates[0].Disposition, updates[0].ArchiveID)
		}
		if updates[1].Disposition != db.VODCatalogDispositionActive || updates[1].ArchiveID == nil || *updates[1].ArchiveID != arch2.ID {
			t.Fatalf("May 19 335m stream = (disp=%q arch=%v), want (active, %s)", updates[1].Disposition, updates[1].ArchiveID, arch2.ID)
		}
	})

	t.Run("Apr 29 / Aug 6 / Sep 3: tail stubs marked fragment, including against ad-truncated 26.23s 17GB main file", func(t *testing.T) {
		aprMain := time.Date(2026, 4, 29, 14, 15, 0, 0, time.UTC)
		aprTail := time.Date(2026, 4, 29, 20, 20, 27, 0, time.UTC) // 6h05m later, inside 17.6GB main's [14:10, 20:32]

		entries := []db.VODCatalogEntry{
			{
				ID:         uuid.New(),
				SourceName: ArchiveOrgTSSourceName,
				ExternalID: "Apr29_2026_14_15_00",
				StartedAt:  aprMain,
				DurationMS: 26_230,          // ad-truncated ffprobe!
				SizeBytes:  17_600_000_000,  // real ~6h02m -> ends ~20:17, +15m tail margin = 20:32
			},
			{
				ID:         uuid.New(),
				SourceName: ArchiveOrgTSSourceName,
				ExternalID: "Apr29_2026_20_20_27",
				StartedAt:  aprTail,
				DurationMS: 8 * 60_000,
				SizeBytes:  350_000_000,
			},
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, nil)
		if updates[0].Disposition != db.VODCatalogDispositionActive {
			t.Fatalf("Apr 29 main = %q, want active", updates[0].Disposition)
		}
		if updates[1].Disposition != db.VODCatalogDispositionFragment {
			t.Fatalf("Apr 29 tail stub = %q, want fragment", updates[1].Disposition)
		}

		// Aug 6 tail stub against a live archive with no HLS catalog entry.
		augMain := time.Date(2026, 8, 6, 13, 0, 0, 0, time.UTC)
		augTail := time.Date(2026, 8, 6, 18, 29, 46, 0, time.UTC)
		liveArch := db.Archive{
			ID:         uuid.New(),
			Source:     db.SourceLive,
			Status:     db.StatusReady,
			StartedAt:  augMain,
			DurationMS: 5*3_600_000 + 40*60_000, // ends 18:40
		}
		augEntries := []db.VODCatalogEntry{
			{
				ID:         uuid.New(),
				SourceName: ArchiveOrgTSSourceName,
				ExternalID: "Aug6_2026_18_29_46",
				StartedAt:  augTail,
				DurationMS: 10 * 60_000,
				SizeBytes:  450_000_000,
			},
		}
		augUpdates := DefaultBroadcastMatcher.ReconcileCatalogEntries(augEntries, []db.Archive{liveArch})
		if augUpdates[0].Disposition != db.VODCatalogDispositionFragment {
			t.Fatalf("Aug 6 standalone tail stub against live archive = %q, want fragment", augUpdates[0].Disposition)
		}

		// Apr 29 unenriched 0.41 GiB tail stub with -23.8m uploader filename clock skew (+16m past HLS end).
		aprHLSStart := time.Date(2026, 4, 29, 14, 15, 0, 0, time.UTC)
		aprHLSDur := int64(5*3_600_000 + 49*60_000) // ends 20:04:00
		aprSkewedTail := time.Date(2026, 4, 29, 20, 20, 27, 0, time.UTC)
		aprSkewEntries := []db.VODCatalogEntry{
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgHLSSourceName,
				ExternalID:  "forsen-20260429-141500",
				TwitchVODID: "2760000001",
				StartedAt:   aprHLSStart,
				DurationMS:  aprHLSDur,
			},
			{
				ID:         uuid.New(),
				SourceName: ArchiveOrgTSSourceName,
				ExternalID: "Apr29_2026_20_20_27",
				StartedAt:  aprSkewedTail,
				DurationMS: 26_230,
				SizeBytes:  410_000_000, // 0.41 GiB -> ~8.4m -> ends 20:28:51 (< 20:04 + 30m)
			},
		}
		aprSkewUpdates := DefaultBroadcastMatcher.ReconcileCatalogEntries(aprSkewEntries, nil)
		if aprSkewUpdates[1].Disposition != db.VODCatalogDispositionFragment {
			t.Fatalf("Apr 29 skewed 0.41 GiB tail stub = %q, want fragment", aprSkewUpdates[1].Disposition)
		}
	})

	t.Run("Jan 6: tiny 3.3m tail archive must NOT claim to cover 11.16 GiB main broadcast", func(t *testing.T) {
		mainStart := time.Date(2026, 1, 6, 15, 0, 38, 0, time.UTC)
		tailArchStart := time.Date(2026, 1, 6, 19, 19, 0, 0, time.UTC)

		entries := []db.VODCatalogEntry{
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan6_2026_15_00_38",
				CanonicalID: "archive_org_ts:Jan6_2026_15_00_38",
				TwitchVODID: "2662722249",
				StartedAt:   mainStart,
				DurationMS:  int64(363 * 60_000), // stale full-VOD header or real 3.73h
				SizeBytes:   11_982_000_000,      // 11.16 GiB (~4h12m -> ends ~19:13..21:03)
			},
		}
		tinyTailArchive := db.Archive{
			ID:              uuid.New(),
			ExternalSource:  ArchiveOrgTSSourceName,
			ExternalID:      strPtr("archive_org_ts:Jan6_2026_19_19_00"),
			Status:          db.StatusReady,
			StartedAt:       tailArchStart,
			DurationMS:      int64(3.3 * 60_000),
			SourceSizeBytes: 160_000_000,
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, []db.Archive{tinyTailArchive})
		if updates[0].Disposition != db.VODCatalogDispositionActive || updates[0].ArchiveID != nil {
			t.Fatalf("Jan 6 main 11.16 GiB entry = (disp=%q arch=%v), want (active, nil)", updates[0].Disposition, updates[0].ArchiveID)
		}
	})

	t.Run("Jan 12 & Jan 29: stale inflated full-VOD duration on partial split stays active and unlinked", func(t *testing.T) {
		jan12P1 := time.Date(2026, 1, 12, 15, 1, 54, 0, time.UTC)
		jan12P2 := time.Date(2026, 1, 12, 15, 42, 28, 0, time.UTC)
		jan12ArchID := uuid.New()

		jan29P1 := time.Date(2026, 1, 29, 16, 45, 31, 0, time.UTC)
		jan29P2 := time.Date(2026, 1, 29, 18, 3, 44, 0, time.UTC)
		jan29ArchID := uuid.New()

		entries := []db.VODCatalogEntry{
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan12_2026_15_01_54",
				CanonicalID: "archive_org_ts:Jan12_2026_15_01_54",
				TwitchVODID: "2668085455",
				StartedAt:   jan12P1,
				DurationMS:  int64(345.7 * 60_000), // stale inflated full-VOD duration!
				SizeBytes:   2_104_000_000,         // 1.96 GiB (~43m)
			},
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan12_2026_15_42_28",
				CanonicalID: "archive_org_ts:Jan12_2026_15_42_28",
				TwitchVODID: "2668085455",
				StartedAt:   jan12P2,
				DurationMS:  int64(305.6 * 60_000),
				SizeBytes:   15_190_000_000,
			},
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan29_2026_16_45_31",
				CanonicalID: "archive_org_ts:Jan29_2026_16_45_31",
				TwitchVODID: "2683501061",
				StartedAt:   jan29P1,
				DurationMS:  int64(250.5 * 60_000), // stale inflated full-VOD duration!
				SizeBytes:   3_994_000_000,         // 3.72 GiB (~82m)
			},
			{
				ID:          uuid.New(),
				SourceName:  ArchiveOrgTSSourceName,
				ExternalID:  "Jan29_2026_18_03_44",
				CanonicalID: "archive_org_ts:Jan29_2026_18_03_44",
				TwitchVODID: "2683501061",
				StartedAt:   jan29P2,
				DurationMS:  int64(172.7 * 60_000),
				SizeBytes:   8_600_000_000,
			},
		}
		archives := []db.Archive{
			{
				ID:              jan12ArchID,
				ExternalSource:  ArchiveOrgTSSourceName,
				ExternalID:      strPtr("archive_org_ts:Jan12_2026_15_42_28"),
				TwitchVODID:     strPtr("2668085455"),
				Status:          db.StatusReady,
				StartedAt:       jan12P2,
				DurationMS:      int64(305.6 * 60_000),
				SourceSizeBytes: 15_190_000_000,
			},
			{
				ID:              jan29ArchID,
				ExternalSource:  ArchiveOrgTSSourceName,
				ExternalID:      strPtr("archive_org_ts:Jan29_2026_18_03_44"),
				TwitchVODID:     strPtr("2683501061"),
				Status:          db.StatusReady,
				StartedAt:       jan29P2,
				DurationMS:      int64(172.7 * 60_000),
				SourceSizeBytes: 8_600_000_000,
			},
		}

		updates := DefaultBroadcastMatcher.ReconcileCatalogEntries(entries, archives)
		if updates[0].Disposition != db.VODCatalogDispositionActive || updates[0].ArchiveID != nil {
			t.Fatalf("Jan 12 Part 1 = (disp=%q arch=%v), want (active, nil)", updates[0].Disposition, updates[0].ArchiveID)
		}
		if updates[1].Disposition != db.VODCatalogDispositionActive || updates[1].ArchiveID == nil || *updates[1].ArchiveID != jan12ArchID {
			t.Fatalf("Jan 12 Part 2 = (disp=%q arch=%v), want (active, %s)", updates[1].Disposition, updates[1].ArchiveID, jan12ArchID)
		}
		if updates[2].Disposition != db.VODCatalogDispositionActive || updates[2].ArchiveID != nil {
			t.Fatalf("Jan 29 Part 1 = (disp=%q arch=%v), want (active, nil)", updates[2].Disposition, updates[2].ArchiveID)
		}
		if updates[3].Disposition != db.VODCatalogDispositionActive || updates[3].ArchiveID == nil || *updates[3].ArchiveID != jan29ArchID {
			t.Fatalf("Jan 29 Part 2 = (disp=%q arch=%v), want (active, %s)", updates[3].Disposition, updates[3].ArchiveID, jan29ArchID)
		}
	})
}

func TestFindBestHLSMatch_RespectsTwitchVODBoundary(t *testing.T) {
	s1 := time.Date(2026, 5, 19, 15, 0, 0, 0, time.UTC)
	s2 := time.Date(2026, 5, 19, 15, 28, 0, 0, time.UTC)

	arch := &db.Archive{
		ID:          uuid.New(),
		TwitchVODID: strPtr("2775792393"),
		StartedAt:   s1,
		DurationMS:  23 * 60_000,
	}
	// Only stream 2's HLS entry exists in catalog; different twitch_vod_id MUST NOT match!
	candidates := []db.VODCatalogEntry{
		{
			SourceName:  ArchiveOrgHLSSourceName,
			ExternalID:  "forsen-20260519-152800",
			TwitchVODID: "2775811111",
			StartedAt:   s2,
			DurationMS:  335 * 60_000,
		},
	}
	if got := DefaultBroadcastMatcher.FindBestHLSMatch(arch, candidates); got != "" {
		t.Fatalf("FindBestHLSMatch crossed Twitch VOD ID boundary and returned %q, want empty", got)
	}

	// Add the true matching HLS entry -> selected cleanly.
	candidates = append(candidates, db.VODCatalogEntry{
		SourceName:  ArchiveOrgHLSSourceName,
		ExternalID:  "forsen-20260519-150000",
		TwitchVODID: "2775792393",
		StartedAt:   s1.Add(3 * time.Second),
		DurationMS:  23 * 60_000,
	})
	if got := DefaultBroadcastMatcher.FindBestHLSMatch(arch, candidates); got != "forsen-20260519-150000" {
		t.Fatalf("FindBestHLSMatch = %q, want forsen-20260519-150000", got)
	}
}

func TestAlignAndClampChapterSpecs_SplitPartOffsetsAndClamping(t *testing.T) {
	vodStart := time.Date(2026, 1, 12, 15, 1, 54, 0, time.UTC)
	specs := []ChapterSpec{
		{OffsetMS: 0, DurationMS: 30 * 60_000, GameName: "Just Chatting"},                 // 15:01:54 .. 15:31:54
		{OffsetMS: 30 * 60_000, DurationMS: 60 * 60_000, GameName: "Minecraft"},          // 15:31:54 .. 16:31:54
		{OffsetMS: 90 * 60_000, DurationMS: 250 * 60_000, GameName: "Elden Ring"},        // 16:31:54 .. 20:41:54
		{OffsetMS: 340 * 60_000, DurationMS: 20 * 60_000, GameName: "Late Outro"},        // 20:41:54 .. 21:01:54
	}

	t.Run("Jan 12 Part 1 (40m): drops chapters past 40m and clamps active game duration", func(t *testing.T) {
		part1Dur := int64(40 * 60_000)
		got := alignAndClampChapterSpecs(specs, part1Dur, vodStart, vodStart)
		if len(got) != 2 {
			t.Fatalf("Part 1 chapters = %+v, want 2", got)
		}
		if got[0].GameName != "Just Chatting" || got[0].OffsetMS != 0 || got[0].DurationMS != 30*60_000 {
			t.Errorf("Part 1 ch[0] = %+v", got[0])
		}
		if got[1].GameName != "Minecraft" || got[1].OffsetMS != 30*60_000 || got[1].DurationMS != 10*60_000 {
			t.Errorf("Part 1 ch[1] = %+v, want clamped 10m duration", got[1])
		}
	})

	t.Run("Jan 12 Part 2 (+40m shift): collapses active game at offset 0 and clamps tail", func(t *testing.T) {
		part2Start := vodStart.Add(40 * time.Minute)
		part2Dur := int64(310 * 60_000) // covers 15:41:54 .. 20:51:54
		got := alignAndClampChapterSpecs(specs, part2Dur, part2Start, vodStart)
		if len(got) != 3 {
			t.Fatalf("Part 2 chapters = %+v, want 3 (Minecraft, Elden Ring, Late Outro)", got)
		}
		// Just Chatting ended at -10m -> dropped.
		// Minecraft started at -10m, ends at +50m -> collapsed to offset 0, dur 50m!
		if got[0].GameName != "Minecraft" || got[0].OffsetMS != 0 || got[0].DurationMS != 50*60_000 {
			t.Errorf("Part 2 ch[0] = %+v, want Minecraft at 0 for 50m", got[0])
		}
		if got[1].GameName != "Elden Ring" || got[1].OffsetMS != 50*60_000 || got[1].DurationMS != 250*60_000 {
			t.Errorf("Part 2 ch[1] = %+v, want Elden Ring at 50m for 250m", got[1])
		}
		// Late Outro starts at 300m, originally 20m -> clamped to 10m so 300m + 10m == 310m!
		if got[2].GameName != "Late Outro" || got[2].OffsetMS != 300*60_000 || got[2].DurationMS != 10*60_000 {
			t.Errorf("Part 2 ch[2] = %+v, want Late Outro at 300m clamped to 10m", got[2])
		}
	})

	t.Run("Jan 29 Part 2 (+78m shift): exact 78m shift and clamping invariant", func(t *testing.T) {
		jan29Start := time.Date(2026, 1, 29, 15, 0, 0, 0, time.UTC)
		part2Start := jan29Start.Add(78 * time.Minute)
		part2Dur := int64(240 * 60_000) // 4h
		got := alignAndClampChapterSpecs(specs, part2Dur, part2Start, jan29Start)
		if len(got) != 2 {
			t.Fatalf("Jan 29 Part 2 chapters = %+v, want 2 (Minecraft, Elden Ring)", got)
		}
		// Minecraft [30m..90m] shifted by -78m -> [0..12m]
		if got[0].GameName != "Minecraft" || got[0].OffsetMS != 0 || got[0].DurationMS != 12*60_000 {
			t.Errorf("Jan 29 ch[0] = %+v, want Minecraft at 0 for 12m", got[0])
		}
		// Elden Ring [90m..340m] shifted by -78m -> [12m..262m], clamped to [12m..240m] (dur 228m)
		if got[1].GameName != "Elden Ring" || got[1].OffsetMS != 12*60_000 || got[1].DurationMS != 228*60_000 {
			t.Errorf("Jan 29 ch[1] = %+v, want Elden Ring at 12m clamped to 228m", got[1])
		}
		for _, ch := range got {
			if ch.OffsetMS < 0 || ch.OffsetMS+ch.DurationMS > part2Dur {
				t.Errorf("clamping invariant violated: %+v (total=%d)", ch, part2Dur)
			}
		}
	})
}

func TestVODCatalogRow_StateAndCanImportAlignment(t *testing.T) {
	archID := uuid.New()
	cases := []struct {
		name      string
		row       db.VODCatalogRow
		wantState string
		wantImp   bool
	}{
		{
			name:      "active missing",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive}},
			wantState: "missing",
			wantImp:   true,
		},
		{
			name:      "active empty failed",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive, ArchiveID: &archID}, ArchiveStatus: db.StatusFailed, ArchiveHasMedia: false},
			wantState: "failed",
			wantImp:   true,
		},
		{
			name:      "active failed with media cannot reimport",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive, ArchiveID: &archID}, ArchiveStatus: db.StatusFailed, ArchiveHasMedia: true},
			wantState: "failed",
			wantImp:   false,
		},
		{
			name:      "active recorded maps to importing",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive, ArchiveID: &archID}, ArchiveStatus: db.StatusRecorded},
			wantState: "importing",
			wantImp:   false,
		},
		{
			name:      "active transcoding maps to importing",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive, ArchiveID: &archID}, ArchiveStatus: db.StatusTranscoding},
			wantState: "importing",
			wantImp:   false,
		},
		{
			name:      "active ready",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionActive, ArchiveID: &archID}, ArchiveStatus: db.StatusReady},
			wantState: "ready",
			wantImp:   false,
		},
		{
			name:      "superseded unarchived cannot import",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionSuperseded}},
			wantState: "superseded",
			wantImp:   false,
		},
		{
			name:      "fragment unarchived cannot import",
			row:       db.VODCatalogRow{VODCatalogEntry: db.VODCatalogEntry{Disposition: db.VODCatalogDispositionFragment}},
			wantState: "fragment",
			wantImp:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.row.State(); got != tc.wantState {
				t.Errorf("State() = %q, want %q", got, tc.wantState)
			}
			if got := tc.row.CanImport(); got != tc.wantImp {
				t.Errorf("CanImport() = %v, want %v", got, tc.wantImp)
			}
		})
	}
}

