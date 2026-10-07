package flux

const (
	defaultChunkSize int64 = 4 << 20 // 4 MiB
	defaultStreams         = 8
	defaultHashAlgo        = "blake3"
)

// config holds resolved session settings. Callers set it via Option.
type config struct {
	chunkSize int64
	streams   int
	hashAlgo  string
	resumeDir string // directory for the resume record; empty → destination dir
}

func defaultConfig() config {
	return config{
		chunkSize: defaultChunkSize,
		streams:   defaultStreams,
		hashAlgo:  defaultHashAlgo,
	}
}

// Option configures a Session.
type Option func(*config)

// WithChunkSize sets the transfer chunk size in bytes.
func WithChunkSize(n int64) Option {
	return func(c *config) {
		if n > 0 {
			c.chunkSize = n
		}
	}
}

// WithStreams sets the number of parallel data streams.
func WithStreams(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.streams = n
		}
	}
}

// WithHashAlgo sets the whole-file hash algorithm (currently only "blake3").
func WithHashAlgo(algo string) Option {
	return func(c *config) {
		if algo != "" {
			c.hashAlgo = algo
		}
	}
}

// WithResumeDir overrides where the receiver stores its resume record.
func WithResumeDir(dir string) Option {
	return func(c *config) { c.resumeDir = dir }
}
