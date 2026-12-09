// Package xinbox implements the transactional inbox pattern and idempotent
// processing for Go: messages delivered at least once are processed exactly
// once, recorded in the same database transaction as your business data.
//
// Work in progress; the API is not stable yet.
package xinbox
