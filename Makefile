.PHONY: test demo bench lint schemas
test:
	python3 -m pytest -q

demo:
	./scripts/demo.sh

bench:
	python3 -m f1stream.cli bench --iterations 60

schemas:
	python3 -m f1stream.cli schemas

record:
	python3 -m f1stream.cli record --session-key $(SESSION) --out data/fixtures/session_$(SESSION)
