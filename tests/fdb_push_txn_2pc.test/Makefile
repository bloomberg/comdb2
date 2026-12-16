export SECONDARY_DB_PREFIX=srcdb

# The tier the dbs reach each other through; must match TIER in runit
ifeq ($(CLUSTER),)
  export CUSTOMLRLPATH=$(CURDIR)/tier_local.lrl
else
  export CUSTOMLRLPATH=$(CURDIR)/tier_cluster.lrl
endif

ifeq ($(TESTSROOTDIR),)
  include ../testcase.mk
else
  include $(TESTSROOTDIR)/testcase.mk
endif
ifeq ($(TEST_TIMEOUT),)
	export TEST_TIMEOUT=5m
endif
