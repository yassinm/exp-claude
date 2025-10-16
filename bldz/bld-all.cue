package bldz

import (
	gen_rel "github.com/unnug/internal/tools/release"
	gen_tasks "github.com/unnug/internal/tools/tasks"
)

release: close(gen_rel)
tasks:   close(gen_tasks)

all: {
	tasks.seq
}

"gen-tasks": {
	tasks.seq
	cmds: [
		"pf-makec",
	]
}

rel: {
	tasks.seq
	"@out": [
		"clean-all",
	]
}

//-------

lint: {
	tasks.seq
	cmds: [
		"cue fmt ./...",
	]
}

"clean-all": {
	tasks.seq
	"@out": "clean"
}

clean: {
	tasks.seq
	cmds: [
		"find . -name \"*.gen.go\" -o -name \"*.gen_test.go\" | xargs rm -f",
	]
}
