package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	Seen    map[string]bool
	ToVisit queue
	Limit   int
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
}

func NewCrawler(intitalLink string, limit int) Crawler {
	return Crawler{
		Seen: map[string]bool{intitalLink: true},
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

func (c *Crawler) clean(parsedPageChannel chan ParsedPage, linkSend chan []string) {

	for page := range parsedPageChannel {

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

// Recives from the fetcher through channel and parse the html to get the links.
// go's html library used here.
func parse(pages chan PageToParse, parsedPageChannel chan ParsedPage) {

	for page := range pages {

		if page.Err != nil {
			parsedPageChannel <- ParsedPage{URL: page.URL}
			continue
		}

		htmlprs, err := html.Parse(page.Body)
		if err != nil {
			fmt.Println("error parsing html:", err)
			parsedPageChannel <- ParsedPage{URL: page.URL}
			continue
		}

		links := []string{}

		for n := range htmlprs.Descendants() {
			if n.Type == html.ElementNode && n.DataAtom == atom.A {
				for _, a := range n.Attr {
					if a.Key == "href" {
						links = append(links, a.Val)
					}
				}
			}
		}

		parsedPageChannel <- ParsedPage{
			URL:   page.URL,
			links: links,
		}
	}
	close(parsedPageChannel)

}

// dispatcher spins up multipe fetcher functions, thus we write in buffered channel.
// If the channel is full then we block and wait till the read page can be sent.
func fetcher(client *http.Client, url string, pagesChannel chan PageToParse) {

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {

		// Send a empty string with error here so the channel dispatcher won't wait for the empty fetch worker.
		pagesChannel <- PageToParse{
			URL: url,
			Err: err,
		}
		return
	}

	req.Header.Set("User-Agent", "Go-Bot/0.1")

	get, err := client.Do(req)
	if err != nil {
		fmt.Println("Request failed:", err)
		pagesChannel <- PageToParse{
			URL: url,
			Err: err,
		}
		return
	}

	body, err := io.ReadAll(get.Body)
	get.Body.Close()

	if err != nil {
		fmt.Println("Error reading body:", err)
		pagesChannel <- PageToParse{
			URL: url,
			Err: err,
		}
		return
	}

	pagesChannel <- PageToParse{
		URL:  url,
		Body: bytes.NewReader(body),
	}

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
func (c *Crawler) Crawl() error {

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
	return nil
}

func main() {

	crawler := NewCrawler("https://quotes.toscrape.com", 500)
	if err := crawler.Crawl(); err != nil {
		fmt.Println(err)
	}

	for link := range crawler.Seen {
		fmt.Println(link)
	}
}
