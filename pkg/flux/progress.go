package flux

// Progress is a snapshot of transfer state, emitted on the channel returned by
// Session.Send / Session.Receive.
type Progress struct {
	File       string // most recently active file (optional)
	BytesDone  int64
	BytesTotal int64
	FilesDone  int
	FilesTotal int
}
