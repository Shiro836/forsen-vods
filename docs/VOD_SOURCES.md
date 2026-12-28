# Forsen VOD Sources & Coverage Map

Reference catalog of known public sources for Forsen stream VODs, chat logs, chapter metadata, and mirrors. Compiled from a snapshot audit dated **2026-12-20** and verified against live public APIs (`archive.org`, `yt-dlp`, `api.twitcharchives.com`, `logs.ivr.fi`, `files.reckful-archive.org`, Odysee/LBRY, Dailymotion).

> Note: External link availability changes over time. Verify item existence before running large backfills.

## Quick Coverage Summary by Era

| Era / Window | Coverage | Primary Sources | Notes |
| --- | --- | --- | --- |
| **2011 - 2013** | Lost (fragments only) | SC2 tournament archives (`sc2casts.com`) | No continuous personal stream VODs survive. |
| **2014 - mid-2016** | Mostly lost | `@rem0vekebab669` (Aug 2014 parts), `@yaisetan` (Nov 2015), `@HearthVoDs`, Youku, SoundCloud Plug.dj mixes | Raw `#forsen` chat begins **2015-04-15** via OverRustleLogs. |
| **Late 2016 - late 2019** | Partial (playthroughs & select raw) | `@BobBobin`, `files.reckful-archive.org`, `@beegod6469`, `forsenvods-youtube-archive`, `xantu`, `demopan` | Mix of 480p-1080p YouTube backups (often baked chat) and raw late-2018/2019 uploads. |
| **2019-12-25 - 2024-10-08** | ~99% raw 1080p60 | `@forsenarchive`, `@forsenbug` monthly packs, `api.twitcharchives.com` chapters | `@forsenbug` fills `@forsenarchive`'s **2021-10** gap. |
| **2024-10-09 - 2025-03-07** | Outage gap (~5 months) | `@ForsenPlays`, `@forsensintro`, `@ForsenVODSlol`, `@forsenbug` (`2024`/`2025` items) | No single unedited `.ts` archive found; ~85-90% reconstructable from intro + gameplay splits. |
| **2025-03-08 - 2026-12** | ~98%+ raw 1080p60 | `@forsenarchive`, `@internetchonker` (from 2026-02-11), `blamedrop` | Minor `@forsenarchive` gap on **2025-04-12 to 2025-04-30**. |

## Tier 1: Internet Archive (`archive.org`)

| Uploader / Item | URL | Dates | Items & Size | Format | Chat | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| **`@forsenarchive`** | https://archive.org/details/@forsenarchive | 2019-12-25 to 2026-12-18 (active daily) | 2,281 items (2,134 non-zero) / 38.35 TB | Raw unmuted 1080p60 `.ts` (~16-20 GB/VOD) | No | Largest single source. Drops `forsen_` from item IDs in 2021+ (e.g. `Oct25_2023_16_04_40`), so keyword search misses ~1,800+ streams; enumerate the account directly. Gaps: **2021-10**, **2024-10-09 to 2025-03-07**, **2025-04-12 to 2025-04-30** (documented at [explanationForNoStreams](https://archive.org/details/explanationForNoStreams)). |
| **`@forsenbug` monthly packs** | https://archive.org/details/@forsenbug | 2020-03 to 2022-12 (34 consecutive months) | 34 items / 16.94 TB | Full `.mp4` + `chat.json` + `metadata.json` (+ `chat.mp4` in 2020-2021) | Yes | Preserves rescued `twitcharchives.com` files, fills **2021-10**, and keeps DMCA react eras (*MasterChef*). 33/34 have live `.torrent`s (`2020-may-forsen-vods` is HTTP-only; `2022-march-forsen-vods` is partial 34.9 GB). |
| **`@forsenbug` yearly archives** | [2023](https://archive.org/details/2023-forsen-archive), [2024](https://archive.org/details/2024-forsen-archive), [2025](https://archive.org/details/2025-forsen-archive), [2026](https://archive.org/details/2025-forsen-archive_202601) | 2023-01 to 2026-12-15 | 4 items / 649.67 GB | ~1,319 daily `chat.json` files + 74 DMCA-struck/unmuted PUBG & GTA `.mp4`s | Yes | Primary `chat.json` store for 2023-2026. Includes 3 `.mp4`s inside the 2025 outage (`2025-01-03` LoL part, `2025-02-27`/`28` unmuted *GTA: TBoGT*) and 10 *GTA V Chaos Mod* VODs (2024-07-22 to 2024-08-01). |
| **`@internetchonker`** | https://archive.org/details/@internetchonker | 2026-02-11 to 2026-12-19 (active daily) | 274 Forsen items / 4.70 TB | Raw Twitch HLS (`twitch-chunked/*.ts` + `.m3u8`, ~16-20 GB/VOD) | No | Native chunked HLS captures. Good redundancy for 2026 (including Halloween `forsen-20261031-150024`). |
| **`xantu`** | [forsenVODs](https://archive.org/details/forsenVODs), [forsenVODs_Atlas](https://archive.org/details/forsenVODs_Atlas) | 2018-10-17 to 2019-01-03 (+ 2020-02-27) | 2 items (45 `.mp4`s, partial overlap) / 815.80 GB | 1080p raw `.mp4` | No | Best raw 1080p source for late-2018 variety and the *Atlas* saga. |
| **`bee-gods-youtube-archive`** (`@forsenbug`) | https://archive.org/details/bee-gods-youtube-archive | ~2017-10 to 2019 | 103 `.mp4`s + `.srt` + `.jpg` / 384.88 GB | 720p/1080p YT `.mp4` | Burned in | Offline mirror of ~25% of Bee God's classic playthroughs. |
| **`forsenvods-youtube-archive`** (`@forsenbug`) | https://archive.org/details/forsenvods-youtube-archive | 2018-01-04 to 2018-08-20 | 216 `.mp4`s + 170 `.srt` + `.jpg` / 325.48 GB | 720p/1080p YT `.mp4` | Stream capture | Mirrors ~99% of `@forsenvods3899` (Jan-Aug 2018 variety/PUBG). |
| **`@bugnio`** | https://archive.org/details/@bugnio | 2018-05 to 2026-12 (active) | 261 items (247 Forsen) / 179.03 GB | `.mp4` reacts, intros, specials | Occasional | YouTube-blocked reacts (*Top Gear*, *South Park*, *MHA*, *Hajime no Ippo*), 2018-05-20 *Dark Sasi* w/ chat, 2020-07-02 Reckful-day final 15m, Sep 2025 Apple Event, Aug-Sep 2024 intros. |
| **`demopan`** | [forsen7daystodie](https://archive.org/details/forsen7daystodie), [forsen-vod-chat-files](https://archive.org/details/forsen-vod-chat-files) | Nov-Dec 2019 | 6 `.mp4`s (96.69 GB) + 10 `chat.json`s (1.17 GB) | Raw `.mp4` + `chat.json` | Yes (separate item) | *7 Days to Die* Parts 1-5, 2019 Birthday VOD, and chat files for Christmas/Superliminal/Valakas. |
| **`bug-for-sen`** | https://archive.org/details/bug-for-sen | Mixed through 2025-2026 | 277 `.mp4`s / 75.60 GB | `.mp4` playthroughs & highlights | Varies | Hidden from standard `forsen` search. Includes *Alan Wake 2*, *ALTF4*, *XCOM 2*, *We Happy Few*. |
| **`forsen-youtube-unarchived-stream`** (`@forsenbug`) | https://archive.org/details/forsen-youtube-unarchived-stream | 2018 - 2020 | 5 `.mp4`s / 42.20 GB | `.mp4` | Burned in | 2018 *I Wanna Be The Boshy* Parts 1-2, *WC3 Reforged*, *HS Battlegrounds*, *Henry Bishop*. |
| **`blamedrop` & misc.** | `blamedrop` (2026-01-25, 2026-01-27, 33.8 GB); [forsenarchive-backup-19-09-22](https://archive.org/details/forsenarchive-backup-19-09-22) (24.6 GB); [forsen-spending-time-with-streamsnipers](https://archive.org/details/forsen-spending-time-with-streamsnipers) (12.1 GB); [forsen-movie-quest-4-19-22](https://archive.org/details/forsen-movie-quest-4-19-22) (3.5 GB) | 2015 - 2026 | ~100+ items / ~90 GB | `.mp4` / `.mkv` / `.webm` | Varies | Targeted single-stream backups; also includes Reckful Spain VODs (`twitch-vod-v174256129`, `v175221689`, `v175943533`). |

### False-Positive Warnings

- **`bogfiles`** (https://archive.org/details/bogfiles, 698.90 GB, tagged `forsen`): Verified false positive containing AI-generated audio/image prompts, **not** Forsen stream VODs.

## Tier 2: YouTube Archive Channels

| Channel | Handle & ID | Status | Videos (1h+) | Hours | Span | Chat | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **Forsen Plays** | [@ForsenPlays](https://www.youtube.com/@ForsenPlays) (`UCjyqq9MiwSrSWBYeqpVb6Pg`) | Active | 3,633 (2,604) | 8,323.5 h | 2020-03 to 2026-12 | Yes | Largest YouTube gameplay archive; stream dates in descriptions. Key for reconstructing Oct 2024 - Mar 2025 gameplay. |
| **GoldArchive** | [@goldarchive-streamarchives9712](https://www.youtube.com/@goldarchive-streamarchives9712) (`UC5VLiowbgNwD1bvntYA1nXQ`) | Inactive | 1,034 (731) | 2,556.5 h | 2021-04 to 2023-10 | Yes | Multi-streamer archive covering Forsen VODs through the `[15:28]` Minecraft record. |
| **Bee God** | [@beegod6469](https://www.youtube.com/@beegod6469) (`UCtTKIBloMf8ohQeBnCD27Gg`) | Inactive | 419 (394) | 1,408.3 h | Mid-2017 to 2020 | Yes | Primary 2017-2020 classic playthrough archive (*Witcher 3*, *Cuphead*, *Dark Souls*, *Bloodborne*, *GTA IV/SA/V*, *Sekiro*, *Subnautica*). |
| **Forsen VODS** | [@ForsenVODSlol](https://www.youtube.com/@ForsenVODSlol) (`UCV_mmXrj0JHY9yVPhkBeteA`) | Active | 506 (202) | 631.7 h | 2024-09-19 to 2026-12-19 | Yes | Started just before `@forsenarchive`'s Oct 2024 outage; daily intros and full playthroughs. |
| **Real Pepega** | [@realpepega6394](https://www.youtube.com/@realpepega6394) (`UC5vP8Q9vBmvIbLR5dxXHi5g`) | Inactive | 570 (254) | 570.7 h | 2019-05 to 2023-04 | Yes | Variety playthroughs (mixed with other streamers). |
| **ForsenTV2** | [@Forsentv2](https://www.youtube.com/@Forsentv2) (`UC4CUne2h49QfRAb7yhhhA9w`) | Inactive | 797 (198) | 526.2 h | 2022 to 2024-01 | Overlay | Playthrough highlights and long event reacts. |
| **Forsen's Giftbox** | [@forsengiftbox](https://www.youtube.com/@forsengiftbox) (`UCF_4E_UCUjpZs-gN-xeb4cg`) | Inactive / takedowns | 543 (196) | 486.1 h | 2021-10 to 2023+ | Yes | Minecraft speedruns, *Elden Ring*, *GeoGuessr*, reacts; backed up on PreserveTube. |
| **podcastsen** | [@forsensintro](https://www.youtube.com/@forsensintro) (`UCxu8wTczF91GIR1cpNv9_7A`) | Inactive (Dec 2025) | 668 (109 1h+, 401 20m+) | 466.3 h | 2023-07-19 to 2025-12-23 | Yes | Complete daily intro/react archive across the Oct 2024 - Mar 2025 outage. |
| **Forsen Archive** | [@ForsenArchive](https://www.youtube.com/@ForsenArchive) (`UCT_0EwSHpjUPkNTL2vKw12A`) | Active | 3,056 (23) | 424.3 h | 2017 - 2022+ mirrors | Varies | Largest YouTube mirror of deleted *FeelsOkayMan* / *ForsenTV* clips and segments. |
| **Bob Bobin** | [@BobBobin](https://www.youtube.com/@BobBobin) (`UCJ2LoHqHU_oEqzTaq-38fRQ`) | Retired (Mar 2017) | 203 (163) | 394.8 h | 2016 to 2017-03 | Stream | Best surviving 2016 - early 2017 playthrough archive (*Dark Souls 3*, *Hotline Miami*, *RE7*, *Nioh*). |
| **ForsenVOD's** | [@forsenvods3899](https://www.youtube.com/@forsenvods3899) (`UC5FIT-5FJDENwHU31ThOk2A`) | Inactive | 216-218 (128) | 344.8 h | 2018-01-04 to 2018-08-20 | Stream | Source channel for `forsenvods-youtube-archive` on Archive.org (2 videos not in IA backup). |
| **forsen full vod archive** | [@forsenfullvodarchive](https://www.youtube.com/@forsenfullvodarchive) (`UCt--YQaMKdkgqE2j6nRpMJg`) | Inactive | 43 (43) | 285.5 h | 2018-10 to 2021-11 | Yes | Full uncut VODs rendered with TwitchDownloader chat. |
| **HorsenVOD** | [@HorsenVOD](https://www.youtube.com/@HorsenVOD) (`UCFkJjZhr73Slgazh172ecsw`) | Active | 51 (51) | 279.7 h | 2025-06-16 to 2025-06-22, 2026-03 to 2026-05 | Stream | Full backups for June 2025 Hearthstone and spring 2026 Minecraft/variety. |
| **Forsen Poro Box / BUGNlO** | [@ForsenPoro](https://www.youtube.com/@ForsenPoro) (`UCq-kg0FC1t_BMNrPO4GTGjg`), [@BUGNlO](https://www.youtube.com/@BUGNlO) (`UCxSQZBWDBV8XBN1Q7vAhDpw`) | Active / legacy | 2,088+ / thousands | 147.6 h+ | 2022 to 2026 | Yes | Reaction-link uploads; deleted reacts mirrored to `archive.org/@bugnio` and PreserveTube. |
| **Forsen's Fishbox** | [@forsensfishbox](https://www.youtube.com/@forsensfishbox) (`UCwpYQi7XXpJsyoAqD_H3Svg`) | Inactive | 1,487 | 130.1 h | 2023 to 2024 | Overlay | Reaction edits; backed up on PreserveTube. |
| **FeelsOkayMan Archiver** | [@feelsokaymanarchiver](https://www.youtube.com/@feelsokaymanarchiver) (`UC-S-5stWFArbOCidm8ODEnA`) | Mirror | 375 | 72.5 h | 2019 - 2022 mirrors | Varies | Salvage mirror of deleted *FeelsOkayMan* videos. |
| **ForsenTV Reuploads** | [@ForsenTVReuploads](https://www.youtube.com/@ForsenTVReuploads) (`UCIuWSjdL7KpoiRLisvoew5Q`) | Active mirror | 166 | 53.1 h | 2017 - 2020 mirrors | Overlay | Reuploads of deleted *ForsenTV* edited playthroughs. |
| **Rare pre-2018 & tournaments** | [@rem0vekebab669](https://www.youtube.com/@rem0vekebab669) (Aug 2014 parts), [@yaisetan](https://www.youtube.com/@yaisetan) (Nov 2015 *Undertale* w/ chat), [@gamehighlights3941](https://www.youtube.com/@gamehighlights3941) (Jul 2016 *Pokemon GO*), [@agenttud](https://www.youtube.com/@agenttud) (Mar 2018+), [@nanitv3515](https://www.youtube.com/@nanitv3515) (22 co-op/IRL vids), [@HearthVoDs](https://www.youtube.com/@HearthVoDs) (2014-2016 HS matches), [sc2casts.com](https://sc2casts.com/) (2011-2013 SC2) | Live | Scattered | ~100+ h | 2011 to 2018 | Varies | Only surviving full/partial 2014-2016 personal stream footage outside short highlights. |

## Chat Log Sources

Raw `#forsen` chat coverage spans nearly 12 unbroken years (**2015-04-15 to 2026-12-19**):

| Source | URL / Endpoint | Coverage | Format & Notes |
| --- | --- | --- | --- |
| **JustLog (`logs.ivr.fi`)** | `https://logs.ivr.fi/list?channel=forsen` and `/channel/forsen/YYYY/MM/DD` | **2017-03-11 to 2026-12-19** (3,468 days, live) | Primary daily JustLog source. Verified starting 2017-03-11 (earlier than commonly cited). |
| **JustLog mirrors (`logs.zonian.dev`, `logs.spanix.team`)** | `https://logs.zonian.dev/instances` | 2017 - 2026 (`logs.spanix.team` from 2024-05-24) | Redundant JustLog/Rustlog routers if `logs.ivr.fi` is missing a day. |
| **`@forsenbug` `chat.json`** | Monthly packs (2020-2022) & yearly archives (2023-2026) on Archive.org | **2020-03 to 2026-12-15** | Full TwitchDownloader-compatible `chat.json` files (plus rendered `chat.mp4` in 2020-2021). |
| **OverRustleLogs (MEGA)** | https://mega.nz/folder/14xzSJBD#hcMWGBUbM5StboHGoNOHrQ | **2015-04-15 to 2018-07** (40 monthly `.7z`s, 1.74 GB, live) | Extends chat replay two years before `logs.ivr.fi`. Parseable with [purarue/overrustle_parser](https://github.com/purarue/overrustle_parser). Also seeded via BitTorrent (`btih:7A63861F5FF7C38ACE611A566F5118E0D8BEBA65`, `Forsen.7z` 1.44 GB). |
| **`demopan` chat files** | https://archive.org/details/forsen-vod-chat-files | Nov - Dec 2019 (10 `chat.json`s, 1.17 GB) | Standalone Twitch chat JSONs for late-2019 streams. |

## `twitcharchives.com` API Status

- **Metadata API: ALIVE (HTTP 200).** `https://api.twitcharchives.com/videos?channel_id=22484632&limit=2000` serves **979 Forsen VODs** (5,727.9 h, **2020-03-24 to 2023-06-14**) with exact Twitch titles, second-level game chapters (`GameName`, `GameId`, `OffsetChanged`, `Length`), and `muteList`.
- **Media files: DEAD (HTTP 404).** Underlying Google Drive `videoFile` and `chatFile` IDs return HTTP 404. Actual video and chat payloads from `twitcharchives.com` were preserved by **`@forsenbug`** on Archive.org (34 monthly packs, 2020-03 to 2022-12).

## Other Mirrors, Regional Platforms & Enrichment

| Platform / Source | URL / Identifier | Coverage & Content | Status |
| --- | --- | --- | --- |
| **Reckful Archive** | https://files.reckful-archive.org/twitch-vods/2017/ | 23 direct `.mp4` files: full Sept 7-24, 2017 Spain IRL trip (480p-1080p) + Jan 21, 2017 Donkey Kong race vs Forsen (720p). | Alive (HTTP 200) |
| **VK Video** | `vkvideo.ru` (`архив \| Валакас \| forsenplays`, `Fitzherald Klocius`, `@forsenboy`) | Full 4-5 h DMCA-mirrored VODs: *GTA V Chaos Mod* Parts 1-10, *GTA:SA Chaos Mod*, Jan 2020 *GTA San Andreas* w/ chat; 306 classic HS/meme vids (2014-2025). | Alive |
| **Odysee / LBRY** | [@Ducksbyy](https://odysee.com/@Ducksbyy), [@forsen:3](https://odysee.com/@forsen:3), `@ForsenPlays` (`claimId: 2533d9e01e66ea70d43f6c5199ebbe4771d17c10`) | 2017 *The Witcher 3* w/ chat (Parts 1-18) + 5 modern 1080p60 `@ForsenPlays` backups. | Alive |
| **Dailymotion** | `@bobbobin` (`x4uwe0m`, `x4v3j38`, `x4uwzgd`, `x4uxj33`, `x4v2eer`, `x4v2jn1`, `x4v3btk`) & `x6cxiso` | 7-part 2016 *Dark Souls 3* Day 2 (~3 h) + 40 m *The Wisp Hour*. | Alive |
| **Bilibili & Youku** | Bilibili `MS05S`; Youku (2014-2016 HS tourneys) | Multi-hour horror VODs (*Alien: Isolation*, *Yuki Onna* w/ chat, *Backrooms Rec.*) and early HS tournament matches. | Alive |
| **PreserveTube** | https://preservetube.com | Playable backups across 9 Forsen YouTube channels, including deleted uploads from *Forsen's Fishbox* and *Forsen's Giftbox*. | Alive |
| **Google Drive & MEGA** | [MEGA OverRustleLogs](https://mega.nz/folder/14xzSJBD#hcMWGBUbM5StboHGoNOHrQ); [GDrive ForsenTV](https://drive.google.com/drive/folders/12BcoqMDz05bc9jsHPeI8oMO4alghBGF5) (15.04 GB); [GDrive 2018 Boshy Pt 1-2](https://drive.google.com/drive/folders/1Ajgq-mdkWDMZRaqOb2WhTutgIx4tlijQ) (7.75 GB); [GDrive 2018-07-27 VOD](https://drive.google.com/file/d/1z65fwHSSTYKdyetVva41OPSess-WQfon/view); [GDrive 2024-05-16 banned-links VOD](https://drive.google.com/file/d/1M0ijCQLrjEnDaU58_gODuHU9S6j2JxcG/view); [GDrive FeelsOkayMan extras](https://drive.google.com/drive/folders/1Nc5yLAI4XBHtX6htiPu9dVYvdi-y6qkR) | Verified mirrors for deleted *ForsenTV*, 2018 *Boshy*, May 2024 banned-links VOD, and pre-2017 chat. Older Gofile/MEGA Vice City links are dead. | Alive |
| **BitTorrent / DHT** | IA `_archive.torrent`s; OverRustleLogs (`btih:7A63861F5FF7C38ACE611A566F5118E0D8BEBA65`); `tchat` (`btih:e273bd03d7b132e713335af160c53c77b1c537a3`, 81.9 GB); `feelsokayman` (`btih:481d39c6810d230ea8d6820e6e810c0678c9d08b`, 303.4 GB) | `feelsokayman` was down to **1 seeder** at audit time. `5. Spain with Forsen` (73 GB) is dead (superseded by Reckful Archive HTTP). | Mixed |
| **Audio & Gachi** | SoundCloud Plug.dj/Pleblist/Drunksen mixes; [repo.seiyoumad.st](https://repo.seiyoumad.st/) | Preserves 2014-2016 audio culture; no full-stream audio-only rips exist. | Alive |
| **Metadata & Indexing** | [TwitchTracker](https://twitchtracker.com/forsen/streams) (from 2016-11-17), [SullyGnome](https://sullygnome.com/channel/forsen) (from 2015-08), [forsen.horse](https://forsen.horse/) (~90k clips metadata), [pacefors](https://github.com/BleachDev/pacefors) (MC splits), [ReactionFinder](https://reactionfinder.com) (1,400+ YT links), [forsen.wiki](https://forsen.wiki/) | Calendar ground truth, game chapters, clip metadata, Minecraft speedrun timestamps, and reaction cross-references. | Alive |
| **Rolling Recorders / Clips** | `streamrecorder.io` (paywalled rolling window), `livestreamfails.com/streamer/forsen` | Ephemeral clips/rolling capture only; not suitable for deep backfill. | Rolling |

## Known Coverage Gaps & True Lost Media

- **2011 - 2013 (SC2 era):** No continuous personal streams survive (tournament matches only).
- **2014 - mid-2016 (Hearthstone / Plug.dj / Pleblist / Drunksen):** Mostly lost beyond isolated YouTube parts, tournaments, SoundCloud mixes, and chat logs starting 2015-04-15.
- **2021-10:** Missing from `@forsenarchive`; covered by `@forsenbug` monthly pack.
- **2024-10-09 to 2025-03-07 (~5 months):** Major `@forsenarchive` outage. No single raw `.ts` source exists; reconstructable from `@forsensintro` + `@ForsenVODSlol` (intros/reacts), `@ForsenPlays` (gameplay with dates), and `@forsenbug` (`2024`/`2025` `chat.json` plus 3 `.mp4`s).
- **2025-04-12 to 2025-04-30:** Secondary `@forsenarchive` outage gap.
- **Permanent losses:** Nani (`nanilul`) solo VODs, Artifact Film Festival streams, and exact footage of banned streams (May/Sep/Nov 2020, Apr 2023) outside short clips and chat logs.

## Audited Empty / Dead Platforms

Confirmed negative or defunct during the 2026-12-20 audit (avoid re-searching unless status changes):

- **CIS / EE (outside VK Video):** Rutube, Dzen, OK.ru (old clips only), Mail.ru Video, NUUM, Plvideo, CDA.pl, Telegram public VOD channels, RuTracker/Rutor/NNM-Club, Yandex Disk / Cloud Mail.ru.
- **East Asian / SEA (outside Bilibili `MS05S` & Youku HS tourneys):** AcFun, Xigua, Tencent Video, Douyu/Huya, AfreecaTV/SOOP, Chzzk, Naver TV/KakaoTV, TGD (shut down), NicoNico (4 meme clips), FC2/Openrec/Mildom.
- **Western alt-video & social:** Rumble (clip comps only), Vimeo, BitChute, PeerTube, DTube, 3Speak, Kick, Veoh (shut down), Minds/Floatplane, Facebook Watch.
- **Defunct Twitch/web trackers:** `twitcharchive.com` (0 Forsen matches pre-Aug 2014), `archiveteam_twitchtv`, `hobune.stream`, `altcensored.com`, `ghostarchive.org`, `pogu.live`, `vods.tv`, `mirror.ninja`, `neatclip`, `twinge.tv`, `rustlesearch.dev`.
