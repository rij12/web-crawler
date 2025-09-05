package crawler

import (
	"golang.org/x/net/html"
	"log/slog"
	"net/http"
	"net/url"
	"time"
)

const (
	linkTag = "a"
	HRefTag = "href"
)

var httpClient = &http.Client{
	Timeout: 15 * time.Second,
}

func newRequest(method, url string) (*http.Request, error) {
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		return nil, err
	}
	// Identify yourself and provide contact info per Wikipedia policy.
	req.Header.Set("User-Agent", "test-crawler/1.0 (+https://github.com/rij12/contact)")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en")
	return req, nil
}

type Crawler struct {
	logger *slog.Logger
}

func NewCrawler(logger *slog.Logger) Crawler {
	return Crawler{
		logger: logger,
	}
}

func (C *Crawler) Crawl(url string) ([]string, bool) {
	C.logger.Debug("GET", slog.String("URL", url))
	request, err := newRequest("GET", url)
	resp, err := httpClient.Do(request)
	if err != nil {
		C.logger.Error(err.Error())
		return nil, false
	}
	defer resp.Body.Close()

	doc, err := html.Parse(resp.Body)

	if err != nil {
		C.logger.Error(err.Error())
	}

	links := parseDocument(doc, url)

	for _, s := range links {
		C.logger.Info(s)
	}
	return links, true
}

func (C *Crawler) processHTTPCodes(resp *http.Response) error {
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted:
		C.logger.Debug("URL Accepted")
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		// TODO - backoff
	default:
		C.logger.Error("error fetching URL",
			slog.String("url", resp.Request.URL.String()),
			slog.Int("http_status_code", resp.StatusCode),
			slog.Any("http_error", resp.Status),
			slog.Time("timestamp", time.Now()),
		)
	}
	return nil
}

func resolveLink(baseURL, href string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(href)
	if err != nil {
		return "", err
	}
	return base.ResolveReference(u).String(), nil
}

func parseDocument(root *html.Node, baseURL string) []string {
	var urlList = make([]string, 0)
	// DFS Search for the links.
	stack := []*html.Node{root}
	for len(stack) > 0 {
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		// Process top node
		if node.Type == html.ElementNode && node.Data == linkTag {
			for _, attr := range node.Attr {
				if attr.Key == HRefTag {
					resolved, err := resolveLink(baseURL, attr.Val)
					if err == nil {
						urlList = append(urlList, resolved)
					}
				}
			}
		}
		// walk nodes children
		for c := node.FirstChild; c != nil; c = c.NextSibling {
			stack = append(stack, c)
		}
	}
	return urlList
}

func handleRobotFile() {
	// TODO
}
