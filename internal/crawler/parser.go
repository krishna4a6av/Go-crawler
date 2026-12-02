package crawler

import (
	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// Recives from the fetcher through channel and parse the html to get the links.
// go's html library used here.
func parse(pages chan PageToParse, parsedPageChannel chan ParsedPage) {

	for page := range pages {

		if page.Err != nil {
			parsedPageChannel <- ParsedPage{
				URL: page.URL,
				Err: page.Err,
			}
			continue
		}

		htmlprs, err := html.Parse(page.Body)
		if err != nil {
			parsedPageChannel <- ParsedPage{
				URL: page.URL,
				Err: err,
			}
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
