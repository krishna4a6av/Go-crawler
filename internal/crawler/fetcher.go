package crawler

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
)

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

	if get.StatusCode < 200 || get.StatusCode >= 300 {
		pagesChannel <- PageToParse{
			URL: url,
			Err: fmt.Errorf("Unsucessfull request"),
		}
		return
	}

	pagesChannel <- PageToParse{
		URL:  url,
		Body: bytes.NewReader(body),
	}

}
