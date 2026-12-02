package main

import (
	"crawler/internal/crawler"
	"fmt"
)

func main() {

	crawler := crawler.NewCrawler("https://quotes.toscrape.com", 500)
	res, err := crawler.Crawl()
	if err != nil {
		fmt.Println(err)
		return
	}

	fmt.Println(res.VisitedURLs)
}
