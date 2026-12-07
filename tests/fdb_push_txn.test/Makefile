export SECONDARY_DB_PREFIX=srcdb
export TERTIARY_DB_PREFIX=rem2

ifeq ($(TESTSROOTDIR),)
  include ../testcase.mk
else
  include $(TESTSROOTDIR)/testcase.mk
endif
ifeq ($(TEST_TIMEOUT),)
	export TEST_TIMEOUT=3m
endif
