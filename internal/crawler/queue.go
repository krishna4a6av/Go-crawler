package crawler

// Queue used for url's
type queue struct {
	value []string
	head  int
}

func (q *queue) Enqueue(val string) {
	q.value = append(q.value, val)
}

func (q *queue) Dequeue() (string, bool) {
	if q.head >= len(q.value) {
		return "", false
	}

	val := q.value[q.head]
	q.head++

	return val, true
}
