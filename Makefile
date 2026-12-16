PY := .venv/bin/python
COLLECT := .venv/bin/ztm-collect
NUMBER := $(or $(N),$(word 2,$(MAKECMDGOALS)))
.PHONY: setup doctor test collect collect-bg start stop status lesson answer hint verify lint

setup:
	uv sync --locked --extra dev --extra pipelines
	$(MAKE) doctor

doctor:
	$(PY) tools/doctor.py

test:
	$(PY) -m pytest --data-report

collect:
	$(COLLECT) once

collect-bg:
	@$(COLLECT) install-agent

start stop status:
	@$(PY) tools/background.py $@

lesson answer hint:
	@$(PY) tools/lessonctl.py $@ $(NUMBER)

ifneq ($(filter lesson answer hint,$(MAKECMDGOALS)),)
ifneq ($(word 2,$(MAKECMDGOALS)),)
$(word 2,$(MAKECMDGOALS)):
	@:
endif
endif

verify:
	$(PY) tools/lessonctl.py verify

lint:
	.venv/bin/ruff check src tests lessons tools
	$(PY) tools/lessonctl.py lint
