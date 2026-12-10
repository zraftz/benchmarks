package main

import (
	"sync/atomic"
	"time"
)

const queueSampleInterval = 10 * time.Millisecond
const queueSampleLimit = 12000

type queueSample struct {
	ElapsedNS int64  `json:"elapsed_ns"`
	Active    int64  `json:"active_workers"`
	Pending   int    `json:"pending_jobs"`
	Offered   uint64 `json:"offered"`
	Completed uint64 `json:"completed"`
	Unsent    uint64 `json:"unsent"`
}

type queueTraceReport struct {
	IntervalNS     int64         `json:"nominal_interval_ns"`
	OmittedSamples int           `json:"omitted_samples"`
	Samples        []queueSample `json:"samples"`
}

type clientQueueTrace struct {
	active                     atomic.Int64
	offered, completed, unsent atomic.Uint64
	stop                       chan struct{}
	result                     chan queueTraceReport
}

func startQueueTrace(start time.Time, jobs <-chan time.Time) *clientQueueTrace {
	trace := &clientQueueTrace{stop: make(chan struct{}), result: make(chan queueTraceReport, 1)}
	go func() {
		ticker := time.NewTicker(queueSampleInterval)
		defer ticker.Stop()
		report := queueTraceReport{IntervalNS: int64(queueSampleInterval)}
		sample := func() queueSample {
			return queueSample{
				ElapsedNS: time.Since(start).Nanoseconds(),
				Active:    trace.active.Load(), Pending: len(jobs),
				Offered: trace.offered.Load(), Completed: trace.completed.Load(),
				Unsent: trace.unsent.Load(),
			}
		}
		for {
			select {
			case <-ticker.C:
				if len(report.Samples) < queueSampleLimit {
					report.Samples = append(report.Samples, sample())
				} else {
					report.OmittedSamples++
				}
			case <-trace.stop:
				report.Samples = append(report.Samples, sample())
				trace.result <- report
				return
			}
		}
	}()
	return trace
}
