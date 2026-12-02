package main

import (
	"crawler/internal/crawler"
	"fmt"
)

func main() {

	c := crawler.NewCrawler("https://quotes.toscrape.com", 500)
	res, err := c.Crawl()
	if err != nil {
		fmt.Println(err)
		return
	}

	fmt.Println(res.VisitedURLs)
}
