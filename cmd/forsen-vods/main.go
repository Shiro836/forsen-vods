package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		printUsage(os.Stderr)
		return 2
	}

	subcmd := args[0]
	switch subcmd {
	case "-h", "--help", "help":
		printUsage(os.Stdout)
		return 0
	case "serve":
		return exitOnErr(runServe(args[1:]))
	case "migrate":
		return exitOnErr(runMigrate(args[1:]))
	case "backfill":
		return exitOnErr(runBackfill(args[1:]))
	case "backfill-chapters":
		return exitOnErr(runBackfillChapters(args[1:]))
	case "sync-catalog":
		return exitOnErr(runSyncCatalog(args[1:]))
	case "prepare-remote":
		return exitOnErr(runPrepareRemote(args[1:]))
	case "remote-transcode":
		return exitOnErr(runRemoteTranscode(args[1:]))
	case "stitch":
		return exitOnErr(runStitch(args[1:]))
	case "unmute-from-archive":
		return exitOnErr(runUnmuteFromArchive(args[1:]))
	case "extract-links":
		return exitOnErr(runExtractLinks(args[1:]))
	case "compute-link-signals":
		return exitOnErr(runComputeLinkSignals(args[1:]))
	case "import-chat":
		return exitOnErr(runImportChat(args[1:]))
	case "index-chat-users":
		return exitOnErr(runIndexChatUsers(args[1:]))
	case "transcode":
		return exitOnErr(runTranscode(args[1:]))
	case "backfill-posters":
		return exitOnErr(runBackfillPosters(args[1:]))
	case "backfill-link-views":
		return exitOnErr(runBackfillLinkViews(args[1:]))
	case "backfill-channel-avatars":
		return exitOnErr(runBackfillChannelAvatars(args[1:]))
	case "bench":
		return exitOnErr(runBench(args[1:]))
	case "reap":
		return exitOnErr(runReap(args[1:]))
	case "grant-role":
		return exitOnErr(runGrantRole(args[1:]))
	case "revoke-role":
		return exitOnErr(runRevokeRole(args[1:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", subcmd)
		printUsage(os.Stderr)
		return 2
	}
}

func exitOnErr(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	return 1
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `forsen-vods — Twitch live DVR, 1080p60 AV1 VOD archive & clip cutter

Usage:
  forsen-vods <command> [flags]

Commands:
  serve            Run the full daemon (HTTP server, live HLS/chat recorder, transcode worker, cutter, reaper)
  migrate          Apply pending embedded PostgreSQL migrations and exit
  backfill         Import past VODs from pluggable sources (twitch, archive_org, archive_org_hls, archive_org_ts)
  backfill-chapters Backfill missing game chapters from TwitchTracker for existing archives
  sync-catalog     Discover & persist the date-sorted external VOD source map into PostgreSQL
  prepare-remote   Resolve VOD playlists + chat into signed remote-transcode job manifests
  remote-transcode Standalone worker: download .ts, encode AV1 + sprites, upload tar bundle
  stitch           Detect and losslessly splice missing prefix/mid/tail gaps from Twitch VOD + JustLog chat
  unmute-from-archive Losslessly replace muted AV1 CMAF audio segments from matching Archive.org HLS streams
  extract-links    Scan Just Chatting (or full VOD) for reacted YouTube links via Vision LLM + YouTube API
  compute-link-signals Compute per-link & per-chapter chat reaction signals for Linkle games
  import-chat      Import JustLog chat replay + 7TV/BTTV/FFZ emotes for an existing archive
  index-chat-users Build packed per-user chat indexes (users.idx.gz + users.dat) for existing archives
  transcode        Manually run sprite generation and AV1 transcode for one archive
  backfill-posters    Generate missing 640x360 poster.webp thumbnails for existing archives
  backfill-link-views      Fetch and store YouTube view counts for archive links (--all to refresh)
  backfill-channel-avatars Fetch and mirror YouTube channel avatars to MinIO (--all to refresh)
  bench            Run the SVT-AV1 / av1_nvenc + libvmaf calibration benchmark suite
  reap             One-shot cleanup of expired clips, orphaned scratch dirs, and aged H.264 sources
  grant-role       Grant a DB-backed role (admin|mod) to a Twitch user
  revoke-role      Revoke a DB-backed role (admin|mod) from a Twitch user

Run "forsen-vods <command> --help" for command-specific flags.
`)
}
