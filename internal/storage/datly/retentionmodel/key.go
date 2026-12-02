// Package retentionmodel declares the shared primary-key shape for private native deletion.
package retentionmodel

type Key struct {
	ID int64 `sqlx:"id,primaryKey"`
}
