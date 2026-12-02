package main

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// Queue used for url's
type queue struct {
	value []string
}

func (q *queue) Enqueue(val string) {
	q.value = append(q.value, val)
}

func (q *queue) Dequeue() (string, bool) {
	if len(q.value) == 0 {
		return "", false
	}

	rm := q.value[0]
	q.value = q.value[1:]

	return rm, true
}

// Crawler struct
type Crawler struct {
	Seen    SafeMap
	ToVisit queue
	Limit   int
}

// To use across goroutines.
type SafeMap struct {
	mu   sync.RWMutex
	data map[string]bool
}

func NewCrawler(intitalLink string, limit int) Crawler {
	return Crawler{
		Seen: SafeMap{data: map[string]bool{intitalLink: true}},
		ToVisit: queue{
			value: []string{intitalLink},
		},
		Limit: limit,
	}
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

// Spin up multiple goroutine with the whole pipeline.
func (c *Crawler) fetcher(client *http.Client, pageUrl string, linksChannel chan []string) {

	req, err := http.NewRequest("GET", pageUrl, nil)
	if err != nil {
		linksChannel <- []string{}
		return
	}

	// Set user agent for request
	req.Header.Set("User-Agent", "Go-Bot/0.1")

	get, err := client.Do(req)
	if err != nil {
		fmt.Println("Request failed:", err)
		linksChannel <- []string{}
		return
	}

	// Checks for get response
	if get.StatusCode < 200 || get.StatusCode >= 300 {
		linksChannel <- []string{}
		return
	}
	if ct := get.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		linksChannel <- []string{}
		return
	}

	defer get.Body.Close()

	// go's html library used here to parse the html
	htmlprs, err := html.Parse(get.Body)
	if err != nil {
		linksChannel <- []string{}
		return
	}

	links := []string{}

	// Get links
	for n := range htmlprs.Descendants() {
		if n.Type == html.ElementNode && n.DataAtom == atom.A {
			for _, a := range n.Attr {
				if a.Key == "href" {
					// Clean and and check if we've seen this link.
					cleanedLink, ok := cleanLink(pageUrl, a.Val)
					if !ok {
						continue
					}

					c.Seen.mu.Lock()
					if c.Seen.data[cleanedLink] {
						c.Seen.mu.Unlock()

						continue
					}

					c.Seen.data[cleanedLink] = true
					c.Seen.mu.Unlock()

					links = append(links, cleanedLink)
				}
			}
		}
	}

	linksChannel <- links
}

// bufferSize does not create much of a change, I expected it to increase from 1 to 8 atleast but its pretty much the same.
// Which means prolly the channels are not blocking for much at any point. (which makes sense as all the fetch worker feed into the same pipiline)
func (c *Crawler) Crawl() error {

	linksChannel := make(chan []string, 32)

	client := &http.Client{
		Timeout: 15 * time.Second,
	}

	crawledPages := 0
	activeFetcherWorker := 0

	// Not limiting the number of worker, fails the request. Probably due to too many request at the very same time.
	// I've just put 124 as I could notice increase till that in raw response time testing, not sure what the optimum number will be but 64-128 seems like the saturation point.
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
			go c.fetcher(client, url, linksChannel)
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

	close(linksChannel)
	return nil

}

func main() {

	crawler := NewCrawler("https://quotes.toscrape.com", 500)
	if err := crawler.Crawl(); err != nil {
		fmt.Println(err)
	}

	for link := range crawler.Seen.data {
		fmt.Println(link)
	}
}
