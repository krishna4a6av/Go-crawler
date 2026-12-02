package crawler

import (
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// Crawler struct
type Crawler struct {
	Seen    map[string]bool
	Visited []string
	Failed  map[string]error
	ToVisit queue
	Limit   int
}

func NewCrawler(intitalLink string, limit int) Crawler {
	return Crawler{
		Seen:    map[string]bool{intitalLink: true},
		Visited: []string{},
		Failed:  map[string]error{},
		ToVisit: queue{
			value: []string{intitalLink},
		},
		Limit: limit,
	}
}

// Structs used to carry data through channels b/w goroutines
type PageToParse struct {
	URL  string
	Body io.Reader
	Err  error
}

type ParsedPage struct {
	URL   string
	links []string
	Err   error
}

// Struct for crawl result
type CrawlResult struct {
	VisitedPages   int
	FailedPages    int
	VisitedURLs    []string
	DiscoveredURLs int
}

func cleanLink(pageUrl string, currentlink string) (string, bool) {

	base, err := url.Parse(pageUrl)
	if err != nil {
		return "", false
	}
	ref, err := url.Parse(currentlink)
	// Filtering other type of links which we cannot crawl, like mailto, ftp, tel etc.
	if err != nil || (ref.Scheme != "" && ref.Scheme != "http" && ref.Scheme != "https") {
		return "", false
	}

	// Deals with both the current link being complete link and a ref
	// if base and ref are different: then resolverefrence return ref's url
	cleaned := base.ResolveReference(ref)
	// Strips the fragments at the end of the url.
	cleaned.Fragment = ""

	return cleaned.String(), true
}

func (c *Crawler) clean(parsedPageChannel chan ParsedPage, linkSend chan []string) {

	for page := range parsedPageChannel {

		if page.Err != nil {
			c.Failed[page.URL] = page.Err
			linkSend <- nil
			continue
		}

		c.Visited = append(c.Visited, page.URL)
		var links []string

		for _, link := range page.links {

			cleanedLink, ok := cleanLink(page.URL, link)
			if !ok {
				continue
			}

			if c.Seen[cleanedLink] {
				continue
			}

			c.Seen[cleanedLink] = true
			links = append(links, cleanedLink)
		}

		linkSend <- links
	}

	close(linkSend)

}

func (c *Crawler) dispatcher(linksChannel chan []string, pagesChannel chan PageToParse) {

	client := &http.Client{
		Timeout: 15 * time.Second,
	}

	crawledPages := 0
	activeFetcherWorker := 0

	// Not limiting the number of worker, fails the request. Probably due to too many request at the very same time.
	// I've just put 128 as I could notice increase till that in raw response time testing, not sure what the optimum number will be but 64-128 seems like the saturation point.
	maxWorkers := 128

	// Empty a pages queue in goroutines -> Read all links from that page in second loop
	// Exit if the queue is empty and activeWorker = 0
	for crawledPages < c.Limit {

		// Condition avoids the overshooting of links above limit.
		for activeFetcherWorker < maxWorkers && crawledPages+activeFetcherWorker < c.Limit {
			url, ok := c.ToVisit.Dequeue()
			if !ok {
				break
			}
			go fetcher(client, url, pagesChannel)
			activeFetcherWorker++
		}

		if activeFetcherWorker == 0 {
			break
		}

		linksRecived := <-linksChannel
		activeFetcherWorker--
		crawledPages++

		for _, link := range linksRecived {
			c.ToVisit.Enqueue(link)
		}
	}

	close(pagesChannel)

}

// bufferSize does not create much of a change, I expected it to increase from 1 to 8 atleast but its pretty much the same.
// Which means prolly the channels are not blocking for much at any point. (which makes sense as all the fetch worker feed into the same pipiline)
func (c *Crawler) Crawl() (CrawlResult, error) {

	bufferSize := 32

	pagesChannel := make(chan PageToParse, bufferSize)
	parsedPagesChannel := make(chan ParsedPage, bufferSize)
	linksChannel := make(chan []string, bufferSize)

	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		c.dispatcher(linksChannel, pagesChannel)
	}()

	go func() {
		defer wg.Done()
		parse(pagesChannel, parsedPagesChannel)
	}()

	go func() {
		defer wg.Done()
		c.clean(parsedPagesChannel, linksChannel)
	}()

	wg.Wait()

	var urls []string

	for _, link := range c.Visited {
		urls = append(urls, link)
	}

	return CrawlResult{
		VisitedPages:   len(c.Visited),
		FailedPages:    len(c.Failed),
		DiscoveredURLs: len(c.Seen),
		VisitedURLs:    urls,
	}, nil
}
