package crawler

import "net/url"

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
