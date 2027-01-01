package commitq

// JobArgs is the data a job carries. Define one type for each kind of job.
//
// The value is saved as JSON and passed to the handler registered for its kind.
type JobArgs interface {
	// Kind names the job type, such as "send_email". It must not be empty or
	// longer than 255 bytes. Don't change it while jobs of this kind are
	// waiting, because workers use it to find the handler.
	Kind() string
}
