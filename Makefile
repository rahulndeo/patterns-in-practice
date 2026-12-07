# Fans every target out to each pattern under patterns/ that has its own
# Makefile. With one pattern today this just runs that one; adding a pattern
# means dropping its own Makefile under patterns/<name>/ and nothing else
# changes here.
PATTERNS := $(wildcard patterns/*)

.PHONY: test test-integration lint vuln build up down demo demo-real

test test-integration lint vuln build up down demo demo-real:
	@for p in $(PATTERNS); do \
		if [ -f "$$p/Makefile" ]; then \
			echo "==> $$p ($@)"; \
			$(MAKE) -C $$p $@ || exit 1; \
		fi; \
	done
