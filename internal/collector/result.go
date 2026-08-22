/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector

const (
	unavailable = "unavailable"
)

type ResultStatus int64

const (
	Collected ResultStatus = iota
	InProgress
	Failed
	Unavailable
)

func (r ResultStatus) String() string {
	switch r {
	case Collected:
		return "collected"
	case InProgress:
		return "in-progress"
	case Failed:
		return "failed"
	case Unavailable:
		return unavailable
	}
	return unavailable
}

type Result struct {
	ResultStatus
	Err error
}
