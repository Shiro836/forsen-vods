package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

func TestIsBlockedScraperUA_BlocksScrapersWithZeroFalsePositives(t *testing.T) {
	mustBlock := []string{
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.4; +https://openai.com/gptbot)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Reflectionbot/1.0; +https://reflection.ai/bot) Chrome/159.0.0.0 Safari/537.36",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; OAI-SearchBot/1.0; +https://openai.com/searchbot)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; ChatGPT-User/1.0; +https://openai.com/bot)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; ClaudeBot/1.0; +claudebot@anthropic.com)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Claude-SearchBot/1.0)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Claude-User/1.0)",
		"anthropic-ai",
		"Mozilla/5.0 (Linux; Android 5.0) AppleWebKit/537.36 (KHTML, like Gecko) Mobile Safari/537.36 (compatible; Bytespider; spider-feedback@bytedance.com)",
		"Mozilla/5.0 (compatible; TikTokSpider; +https://www.tiktok.com)",
		"meta-externalagent/1.1 (+https://developers.facebook.com/docs/sharing/webmasters/crawler)",
		"meta-externalfetcher/1.1",
		"meta-webindexer/1.1",
		"FacebookBot",
		"Mozilla/5.0 (Linux; Android 6.0.1; Nexus 5X Build/MMB29P) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36 (compatible; GoogleOther)",
		"Mozilla/5.0 (compatible; Google-CloudVertexBot; +https://cloud.google.com/)",
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_10_1) AppleWebKit/600.2.5 (KHTML, like Gecko) Version/8.0.2 Safari/600.2.5 (Amazonbot/0.1; +https://developer.amazon.com/support/amazonbot)",
		"CCBot/2.0 (https://commoncrawl.org/faq/)",
		"cohere-ai",
		"cohere-training-data-crawler",
		"Mozilla/5.0 (compatible; AI2Bot/1.0; +https://allenai.org/crawler)",
		"Ai2Bot-Dolma/1.0",
		"MistralAI-User/1.0",
		"DeepSeekBot/1.0",
		"GrokBot/1.0",
		"xAI-Grok/1.0",
		"PerplexityBot/1.0 (+https://perplexity.ai/perplexitybot)",
		"Perplexity-User/1.0",
		"Qwenbot/1.0",
		"MoonshotBot/1.0",
		"Webzio-Extended",
		"omgilibot/0.4",
		"Diffbot/0.1 (+http://www.diffbot.com)",
		"Timpibot/0.8",
		"ImagesiftBot",
		"PetalBot; +https://webmaster.petalsearch.com/site/petalbot",
		"Brightbot 1.0",
		"FirecrawlAgent/1.0",
		"Scrapy/2.11.2 (+https://scrapy.org)",
		"Kangaroo Bot",
		"FriendlyCrawler",
		"YouBot/1.0",
		"DuckAssistBot/1.0",
		"ExaBot/1.0",
		"Manus-User/1.0",
		"Devin/1.0",
		"Buck/2.4.2",
		"Mozilla/5.0 (compatible; AhrefsBot/7.0; +http://ahrefs.com/robot/)",
		"Mozilla/5.0 (compatible; SemrushBot/7~bl; +http://www.semrush.com/bot.html)",
		"Mozilla/5.0 (compatible; MJ12bot/v1.4.8; http://mj12bot.com/)",
		"Mozilla/5.0 (compatible; DotBot/1.2; +https://opensiteexplorer.org/dotbot)",
		"Mozilla/5.0 (compatible; BLEXBot/1.0; +http://webmeup-crawler.com/)",
		"Barkrowler/0.9 (+https://babbar.tech/crawler)",
		"DataForSeoBot/1.0",
		"Mozilla/5.0 (compatible; Baiduspider/2.0; +http://www.baidu.com/search/spider.html)",
		"Sogou web spider/4.0(+http://www.sogou.com/docs/help/webmasters.htm#07)",
		"Mozilla/5.0 (compatible; YandexBot/3.0; +http://yandex.com/bots)",
		"TurnitinBot/3.0",
		"Screaming Frog SEO Spider/20.0",
	}
	for _, ua := range mustBlock {
		if !IsBlockedScraperUA(ua) {
			t.Errorf("expected IsBlockedScraperUA(%q) = true, want blocked", ua)
		}
	}

	mustAllowSitewide := []string{
		// Real desktop & mobile browsers
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:148.0) Gecko/20100101 Firefox/148.0",
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.2 Safari/605.1.15",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36 Edg/134.0.0.0",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36 OPR/118.0.0.0",
		"Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) SamsungBrowser/25.0 Chrome/121.0.0.0 Mobile Safari/537.36",
		// Browsers that break when bare Yandex/Sogou/Baidu/Facebook tokens are naively blocked
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 YaBrowser/24.12.0.0 Safari/537.36",
		"Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) SogouMobileBrowser/5.28.1 Mobile Safari/537.36",
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 baiduboxapp/13.45.0.10",
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/21E219 [FBAN/FBIOS;FBAV/458.0.0.0]",
		// OpenGraph embed unfurlers (Discord, Twitter, Telegram, WhatsApp, Slack, Reddit, Facebook)
		"Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)",
		"Twitterbot/1.0",
		"TelegramBot (like TwitterBot)",
		"WhatsApp/2.24.10.80 A",
		"Slackbot-LinkExpanding 1.0 (+https://api.slack.com/robots)",
		"redditbot/1.0",
		"facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)",
		// Standard search engines
		"Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
		"Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)",
		"DuckDuckBot/1.1; (+http://duckduckgo.com/duckduckbot.html)",
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/13.1.1 Safari/605.1.15 (Applebot/0.1; +http://www.apple.com/go/applebot)",
		// Legitimate CLI media/download tools
		"curl/8.12.1",
		"Wget/1.24.5",
		"yt-dlp/2026.01.01",
		"aria2/1.37.0",
		"Lavf/61.7.100",
		"mpv 0.39.0",
		"VLC/3.0.21 LibVLC/3.0.21",
	}
	for _, ua := range mustAllowSitewide {
		if IsBlockedScraperUA(ua) {
			t.Errorf("FALSE POSITIVE: IsBlockedScraperUA(%q) = true, want allowed", ua)
		}
	}
}

func TestIsBlockedDownloadUA_BlocksCrawlersAllowsBrowsersScriptsAndCLITools(t *testing.T) {
	mustBlockOnDownload := []string{
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.4; +https://openai.com/gptbot)",
		"Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Reflectionbot/1.0; +https://reflection.ai/bot)",
		"Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
		"Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)",
		"facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)",
	}
	for _, ua := range mustBlockOnDownload {
		if !IsBlockedDownloadUA(ua) {
			t.Errorf("expected IsBlockedDownloadUA(%q) = true, want blocked", ua)
		}
	}

	mustAllowOnDownload := []string{
		"",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:148.0) Gecko/20100101 Firefox/148.0",
		"curl/8.12.1",
		"Wget/1.24.5",
		"yt-dlp/2026.01.01",
		"aria2/1.37.0",
		"Lavf/61.7.100",
		"mpv 0.39.0",
		"VLC/3.0.21 LibVLC/3.0.21",
		"python-requests/2.32.3",
		"aiohttp/3.11.0",
		"Go-http-client/1.1",
		"axios/1.7.9",
		"undici",
	}
	for _, ua := range mustAllowOnDownload {
		if IsBlockedDownloadUA(ua) {
			t.Errorf("FALSE POSITIVE on download: IsBlockedDownloadUA(%q) = true, want allowed", ua)
		}
	}
}

func TestBotGuardMiddleware_RobotsTxtAndXRobotsTag(t *testing.T) {
	srv, fdb, _, av1ID, _, _ := setupVODDownloadFixtures(t)

	// 1. robots.txt is always 200 OK even for blocked scrapers so polite bots stop crawling.
	reqRobots := httptest.NewRequest(http.MethodGet, "/robots.txt", nil)
	reqRobots.Header.Set("User-Agent", "Mozilla/5.0 (compatible; GPTBot/1.4; +https://openai.com/gptbot)")
	recRobots := httptest.NewRecorder()
	srv.ServeHTTP(recRobots, reqRobots)
	if recRobots.Code != http.StatusOK {
		t.Fatalf("GET /robots.txt for GPTBot status = %d, want 200", recRobots.Code)
	}
	body := recRobots.Body.String()
	for _, want := range []string{"User-agent: GPTBot", "User-agent: Reflectionbot", "User-agent: Google-Extended", "User-agent: Applebot-Extended", "User-agent: Discordbot", "Disallow: /vod/*/download"} {
		if !strings.Contains(body, want) {
			t.Errorf("/robots.txt missing %q", want)
		}
	}

	// 2. GPTBot gets 403 on /vod/{id}/download and does NOT increment download counters.
	beforeSiteBlocked := promMetricVal(t, metrics.BotsBlockedTotal.WithLabelValues("site"))
	reqBotDL := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
	reqBotDL.Header.Set("User-Agent", "Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; GPTBot/1.4; +https://openai.com/gptbot)")
	recBotDL := httptest.NewRecorder()
	srv.ServeHTTP(recBotDL, reqBotDL)
	if recBotDL.Code != http.StatusForbidden {
		t.Fatalf("GPTBot GET /vod/{id}/download status = %d, want 403", recBotDL.Code)
	}
	if got := promMetricVal(t, metrics.BotsBlockedTotal.WithLabelValues("site")); got != beforeSiteBlocked+1 {
		t.Errorf("BotsBlockedTotal(site) = %v, want %v", got, beforeSiteBlocked+1)
	}
	if got := fdb.siteCounters[db.SiteCounterVODDownloadsCompleted]; got != 0 {
		t.Errorf("GPTBot incremented vod_downloads_completed to %d, want 0", got)
	}

	// 3. Discordbot can fetch /vod/{id} for OpenGraph embeds, but gets 403 on /vod/{id}/download.
	reqDiscordPage := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String(), nil)
	reqDiscordPage.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)")
	recDiscordPage := httptest.NewRecorder()
	srv.ServeHTTP(recDiscordPage, reqDiscordPage)
	if recDiscordPage.Code != http.StatusOK {
		t.Fatalf("Discordbot GET /vod/{id} status = %d, want 200 (OG embed)", recDiscordPage.Code)
	}
	if !strings.Contains(recDiscordPage.Body.String(), `rel="nofollow noopener"`) {
		t.Errorf("VOD page download button missing rel=\"nofollow noopener\"")
	}
	if got := recDiscordPage.Header().Get("X-Robots-Tag"); got != "noai, noimageai" {
		t.Errorf("GET /vod/{id} X-Robots-Tag = %q, want %q", got, "noai, noimageai")
	}

	beforeDLBlocked := promMetricVal(t, metrics.BotsBlockedTotal.WithLabelValues("download"))
	reqDiscordDL := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
	reqDiscordDL.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)")
	recDiscordDL := httptest.NewRecorder()
	srv.ServeHTTP(recDiscordDL, reqDiscordDL)
	if recDiscordDL.Code != http.StatusForbidden {
		t.Fatalf("Discordbot GET /vod/{id}/download status = %d, want 403", recDiscordDL.Code)
	}
	if got := promMetricVal(t, metrics.BotsBlockedTotal.WithLabelValues("download")); got != beforeDLBlocked+1 {
		t.Errorf("BotsBlockedTotal(download) = %v, want %v", got, beforeDLBlocked+1)
	}

	// 4. Faceted /links?q=test gets noindex, follow, noai, noimageai.
	reqFacet := httptest.NewRequest(http.MethodGet, "/links?q=forsen", nil)
	reqFacet.Header.Set("User-Agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36")
	recFacet := httptest.NewRecorder()
	srv.ServeHTTP(recFacet, reqFacet)
	if recFacet.Code != http.StatusOK {
		t.Fatalf("GET /links?q=forsen status = %d, want 200", recFacet.Code)
	}
	if got := recFacet.Header().Get("X-Robots-Tag"); got != "noindex, follow, noai, noimageai" {
		t.Errorf("GET /links?q=forsen X-Robots-Tag = %q, want %q", got, "noindex, follow, noai, noimageai")
	}
}
