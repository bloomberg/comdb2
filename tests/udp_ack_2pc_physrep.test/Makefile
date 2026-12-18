export SECONDARY_DB_PREFIX=s1
export CHECK_DB_AT_FINISH=0

# The tier the dbs reach each other through; must match TIER in runit.
# The test needs a cluster, so there is no single-node tier.
export CUSTOMLRLPATH=$(CURDIR)/tier_cluster.lrl

ifeq ($(TESTSROOTDIR),)
  include ../testcase.mk
else
  include $(TESTSROOTDIR)/testcase.mk
endif
ifeq ($(TEST_TIMEOUT),)
  export TEST_TIMEOUT=12m
endif
