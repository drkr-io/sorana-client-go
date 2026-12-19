// Package sorana is the reference Go client for the Sorana voice engine's
// sorana.v1 protocol.
//
// Connect to the daemon with DialUnix or DialMTLS. An Agent holds the one
// multiplexed Agent.Connect stream, announces the "resume" feature, routes
// each Session's messages to its own SessionHandler and resumes Sessions
// with last_seq after a reconnect or, with a FileStore, an Agent restart.
// A ResponseWriter streams a Response's text with code-point offsets.
// CallControl brings calls into Sorana with Attach and manages them with
// Detach and UpdateKeys.
//
// Text offsets throughout sorana.v1 count Unicode code points, which are
// Go runes.
package sorana
