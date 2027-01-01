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

// Job is what a handler receives: one attempt at running a job.
type Job[T JobArgs] struct {
	// ID identifies the job. It stays the same when the job is retried.
	ID int64

	// Attempt is the number of this attempt, starting at 1.
	Attempt int

	// MaxAttempts is how many attempts the job can have before it becomes dead.
	MaxAttempts int

	// Args is the data the job was enqueued with.
	Args T
}
