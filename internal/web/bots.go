package web

import (
	"net/http"
	"regexp"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

// blockedScraperUARe matches self-identifying AI/LLM training crawlers, AI search
// indexers, AI fetchers/agents, and aggressive SEO/commercial scrapers.
// Every token is boundary-anchored so it cannot false-positive on real browsers
// (Chrome, Firefox, Safari, Edge, Brave, Opera, Vivaldi, SamsungBrowser,
// YaBrowser, SogouMobileBrowser, baiduboxapp), OpenGraph embed unfurlers
// (Discordbot, Twitterbot, TelegramBot, WhatsApp, Slackbot, redditbot,
// facebookexternalhit), standard search engines (Googlebot, Bingbot,
// DuckDuckBot, Applebot), or CLI media tools (curl, Wget, yt-dlp, aria2,
// ffmpeg/Lavf, mpv, VLC).
var blockedScraperUARe = regexp.MustCompile(
	`(?i)(?:^|[\s(/;,])(?:` +
		// Tier 1A: AI/LLM training, dataset & bulk scraping crawlers
		`GPTBot|OAI-AdsBot|` +
		`ClaudeBot|Claude-Web|anthropic-ai|` +
		`Bytespider|TikTokSpider|` +
		`Meta-ExternalAgent|FacebookBot|` +
		`GoogleOther|Google-CloudVertexBot|` +
		`Amazonbot|CCBot|` +
		`cohere-ai|cohere-training-data-crawler|` +
		`AI2Bot|Ai2Bot-Dolma|` +
		`MistralAI-Training|MistralBot|` +
		`DeepSeekBot|` +
		`GrokBot|xAI-Grok|xAI-Bot|` +
		`Reflectionbot|` +
		`Qwenbot|TongyiBot|Hunyuan|MoonshotBot|` +
		`SBIntuitionsBot|Cotoyogi|` +
		`Webzio-Extended|omgili|omgilibot|` +
		`Diffbot|Timpibot|ImagesiftBot|img2dataset|` +
		`PetalBot|Brightbot|FirecrawlAgent|Firecrawl|` +
		`Crawlspace|Panscient|TerraCotta|VelenPublicWebCrawler|` +
		`QualifiedBot|WRTNBot|Scrapy|` +
		`Kangaroo Bot|FriendlyCrawler|PanguBot|ICC-Crawler|ISSCyberRiskCrawler|` +
		// Tier 1B: AI search & retrieval indexers
		`OAI-SearchBot|Claude-SearchBot|PerplexityBot|MistralAI-Index|` +
		`Amzn-SearchBot|meta-webindexer|Grok-DeepSearch|xAI-SearchBot|` +
		`Kimi-SearchBot|SBIntuitions-SearchBot|YouBot|DuckAssistBot|` +
		`ExaBot|LinerBot|iAskBot|iaskspider|TavilyBot|` +
		// Tier 1C: User-triggered AI fetchers & autonomous browser agents
		`ChatGPT-User|Claude-User|claude-code|Perplexity-User|MistralAI-User|` +
		`Meta-ExternalFetcher|Gemini-Deep-Research|Google-NotebookLM|` +
		`GoogleAgent-Mariner|GrokAgent|Kimi-User|Liner-User|` +
		`Manus-User|NovaAct|Devin-CLI|` +
		// Aggressive SEO & commercial harvesting bots
		`AhrefsBot|SemrushBot|MJ12bot|DotBot|rogerbot|BLEXBot|Barkrowler|` +
		`DataForSeoBot|SeekportBot|AwarioBot|AwarioSmartBot|AwarioRssBot|` +
		`SeznamBot|Baiduspider|MegaIndex|Serpstatbot|TurnitinBot|` +
		`ZoominfoBot|LinkpadBot|Screaming Frog SEO Spider|MauiBot|ltx71|` +
		`CriteoBot|GrapeshotCrawler|YandexBot` +
		`)(?:[\s()/;:,]|$)` +
		// Tokens that require explicit trailing slash or multi-word phrasing to avoid false positives
		`|(?i)(?:^|[\s(/;,])(?:Buck/|Devin/|Turnitin(?:/|\s|\)|$)|Sogou\s+(?:web|inst|Pic|head|Orion|Test)\s+spider)`,
)

// blockedDownloadOnlyUARe blocks additional crawlers, link-preview unfurlers,
// headless browser frameworks, and generic HTTP scraping libraries strictly on
// multi-GB file download endpoints (/vod/{id}/download, /clips/{id}/download).
// Real browsers and user media tools (curl, Wget, yt-dlp, aria2, ffmpeg, mpv, VLC)
// remain allowed.
var blockedDownloadOnlyUARe = regexp.MustCompile(
	`(?i)(?:^|[\s(/;,])(?:` +
		`Googlebot|Bingbot|DuckDuckBot|Applebot|Slurp|Yandex|` +
		`Discordbot|Twitterbot|TelegramBot|WhatsApp|Slackbot|redditbot|facebookexternalhit|LinkedInBot|Pinterestbot|` +
		`HeadlessChrome|PhantomJS|Puppeteer|Playwright|Selenium|webdriver|` +
		`python-requests|python-urllib|aiohttp|httpx|libwww-perl|Apache-HttpClient|okhttp|axios|node-fetch|undici|Go-http-client|RestSharp|WinHTTP` +
		`)(?:[\s()/;:,]|$)`,
)

// IsBlockedScraperUA reports whether ua identifies a blocked AI/LLM or
// aggressive SEO/commercial scraper.
func IsBlockedScraperUA(ua string) bool {
	if ua == "" {
		return false
	}
	return blockedScraperUARe.MatchString(ua)
}

// IsBlockedDownloadUA reports whether ua is blocked from downloading full VODs
// or clips (/vod/{id}/download, /clips/{id}/download).
func IsBlockedDownloadUA(ua string) bool {
	if ua == "" {
		return false
	}
	return blockedScraperUARe.MatchString(ua) || blockedDownloadOnlyUARe.MatchString(ua)
}

func isDownloadEndpointPath(path string) bool {
	return (strings.HasPrefix(path, "/vod/") || strings.HasPrefix(path, "/clips/")) &&
		strings.HasSuffix(path, "/download")
}

// robotsTagForRequest returns the X-Robots-Tag header value for r.
// Downloads, media, chat chunks, partials, admin/mod/API routes, and faceted
// search/filter/pagination query permutations receive strict noindex/nofollow;
// canonical public pages emit the additive noai/noimageai opt-out signal.
func robotsTagForRequest(r *http.Request) string {
	p := r.URL.Path
	switch {
	case p == "/robots.txt" || p == "/api/health":
		return ""
	case isDownloadEndpointPath(p),
		strings.HasPrefix(p, "/media/"),
		strings.HasPrefix(p, "/partials/"),
		strings.Contains(p, "/partials/"),
		strings.Contains(p, "/chat"),
		strings.HasPrefix(p, "/api/"),
		strings.HasPrefix(p, "/admin"),
		strings.HasPrefix(p, "/mod"),
		strings.HasPrefix(p, "/jobs"),
		strings.HasPrefix(p, "/auth/"),
		p == "/login",
		p == "/sse",
		strings.HasPrefix(p, "/games/") && (strings.Contains(p, "/sessions") || strings.HasPrefix(p, "/games/asset/")):
		return "noindex, nofollow, noarchive, noai, noimageai"
	case (p == "/links" || p == "/vods") && r.URL.RawQuery != "":
		return "noindex, follow, noai, noimageai"
	default:
		return "noai, noimageai"
	}
}

func (s *Server) botGuardMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == "/robots.txt" || p == "/api/health" || isRemoteBundleUploadPath(p) {
			next.ServeHTTP(w, r)
			return
		}
		ua := r.UserAgent()
		if IsBlockedScraperUA(ua) {
			metrics.BotsBlockedTotal.WithLabelValues("site").Inc()
			w.Header().Set("X-Robots-Tag", "noindex, nofollow, noarchive, noai, noimageai")
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		if isDownloadEndpointPath(p) && IsBlockedDownloadUA(ua) {
			metrics.BotsBlockedTotal.WithLabelValues("download").Inc()
			w.Header().Set("X-Robots-Tag", "noindex, nofollow, noarchive, noai, noimageai")
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

const robotsTxtBody = `# BAJ VODS (vods.forsen.fun) — AI & bulk scraper opt-out policy

# AI / LLM training, search & autonomous agent crawlers (blocked)
User-agent: GPTBot
User-agent: OAI-SearchBot
User-agent: OAI-AdsBot
User-agent: ChatGPT-User
User-agent: ClaudeBot
User-agent: Claude-SearchBot
User-agent: Claude-User
User-agent: Claude-Web
User-agent: anthropic-ai
User-agent: claude-code
User-agent: Bytespider
User-agent: TikTokSpider
User-agent: Meta-ExternalAgent
User-agent: Meta-ExternalFetcher
User-agent: meta-webindexer
User-agent: FacebookBot
User-agent: Google-Extended
User-agent: GoogleOther
User-agent: Google-CloudVertexBot
User-agent: Google-NotebookLM
User-agent: GoogleAgent-Mariner
User-agent: Gemini-Deep-Research
User-agent: Applebot-Extended
User-agent: Amazonbot
User-agent: Amzn-SearchBot
User-agent: PerplexityBot
User-agent: Perplexity-User
User-agent: Reflectionbot
User-agent: CCBot
User-agent: cohere-ai
User-agent: cohere-training-data-crawler
User-agent: AI2Bot
User-agent: Ai2Bot-Dolma
User-agent: MistralAI-Training
User-agent: MistralAI-Index
User-agent: MistralAI-User
User-agent: MistralBot
User-agent: DeepSeekBot
User-agent: GrokBot
User-agent: Grok-DeepSearch
User-agent: GrokAgent
User-agent: xAI-Grok
User-agent: xAI-Bot
User-agent: xAI-SearchBot
User-agent: Qwenbot
User-agent: TongyiBot
User-agent: Hunyuan
User-agent: MoonshotBot
User-agent: Kimi-SearchBot
User-agent: Kimi-User
User-agent: SBIntuitionsBot
User-agent: SBIntuitions-SearchBot
User-agent: Cotoyogi
User-agent: Webzio-Extended
User-agent: omgili
User-agent: omgilibot
User-agent: Diffbot
User-agent: Timpibot
User-agent: ImagesiftBot
User-agent: img2dataset
User-agent: PetalBot
User-agent: Brightbot
User-agent: FirecrawlAgent
User-agent: Firecrawl
User-agent: Crawlspace
User-agent: Panscient
User-agent: TerraCotta
User-agent: VelenPublicWebCrawler
User-agent: QualifiedBot
User-agent: WRTNBot
User-agent: Scrapy
User-agent: Kangaroo Bot
User-agent: FriendlyCrawler
User-agent: PanguBot
User-agent: ICC-Crawler
User-agent: ISSCyberRiskCrawler
User-agent: YouBot
User-agent: DuckAssistBot
User-agent: ExaBot
User-agent: LinerBot
User-agent: Liner-User
User-agent: iAskBot
User-agent: iaskspider
User-agent: TavilyBot
User-agent: Manus-User
User-agent: NovaAct
User-agent: Devin
User-agent: AhrefsBot
User-agent: SemrushBot
User-agent: MJ12bot
User-agent: DotBot
User-agent: rogerbot
User-agent: BLEXBot
User-agent: Barkrowler
User-agent: DataForSeoBot
User-agent: SeekportBot
User-agent: AwarioBot
User-agent: AwarioSmartBot
User-agent: AwarioRssBot
User-agent: SeznamBot
User-agent: Sogou web spider
User-agent: Baiduspider
User-agent: MegaIndex
User-agent: Serpstatbot
User-agent: TurnitinBot
User-agent: ZoominfoBot
User-agent: Buck
User-agent: LinkpadBot
User-agent: Screaming Frog SEO Spider
User-agent: MauiBot
User-agent: ltx71
User-agent: CriteoBot
User-agent: GrapeshotCrawler
User-agent: YandexBot
Disallow: /

# Link preview / OpenGraph embed unfurlers (allow previews + poster thumbnails, never downloads)
User-agent: Discordbot
User-agent: Twitterbot
User-agent: TelegramBot
User-agent: WhatsApp
User-agent: Slackbot
User-agent: redditbot
User-agent: facebookexternalhit
Allow: /
Allow: /media/archives/*/thumbs/
Allow: /media/assets/
Disallow: /vod/*/download
Disallow: /clips/*/download
Disallow: /vod/*/chat/
Disallow: /sse
Disallow: /api/
Disallow: /admin
Disallow: /mod
Disallow: /jobs
Disallow: /auth/

# Standard search engines (index canonical pages only; block downloads, media & filter crawl traps)
User-agent: *
Allow: /
Disallow: /vod/*/download
Disallow: /clips/*/download
Disallow: /vod/*/chat/
Disallow: /media/
Disallow: /partials/
Disallow: /vods/partials/
Disallow: /links/partials/
Disallow: /vod/*/partials/
Disallow: /sse
Disallow: /admin
Disallow: /mod
Disallow: /jobs
Disallow: /api/
Disallow: /auth/
Disallow: /login
Disallow: /games/*/sessions
Disallow: /*?*q=
Disallow: /*?*page=
Disallow: /*?*sort=
Disallow: /*?*dir=
Disallow: /*?*channel=
Disallow: /*?*game=
Disallow: /*?*date_from=
Disallow: /*?*date_to=
Disallow: /*?*min_views=
`

func (s *Server) handleRobotsTxt(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write([]byte(robotsTxtBody))
}
