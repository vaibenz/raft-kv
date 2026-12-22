# Zero dependency build: only a JDK 21+ is needed.
JAVAC ?= javac
JAVA  ?= java
MAIN_SRC := $(shell find src/main/java -name '*.java')
TEST_SRC := $(shell find src/test/java -name '*.java')

.PHONY: build test chaos sim mutations bench lsm-bench jar clean

build: out/main/.built

out/main/.built: $(MAIN_SRC)
	@mkdir -p out/main
	$(JAVAC) --release 21 -Xlint:all -Werror -d out/main $(MAIN_SRC)
	@touch $@

out/test/.built: out/main/.built $(TEST_SRC)
	@mkdir -p out/test
	$(JAVAC) --release 21 -Xlint:all -Werror -cp out/main -d out/test $(TEST_SRC)
	@touch $@

test: out/test/.built
	$(JAVA) -ea -cp out/main:out/test raftkv.TestRunner

# Longer randomized fault injection run: make chaos CHAOS_SECONDS=120
# Reproduce a failure exactly with: make chaos SEED=<seed printed by the failing run>
CHAOS_SECONDS ?= 60
chaos: out/test/.built
	$(JAVA) -ea -Dchaos.seconds=$(CHAOS_SECONDS) $(if $(SEED),-Dseed=$(SEED)) -cp out/main:out/test raftkv.TestRunner ChaosTest

# Deterministic simulation: make sim SEEDS=1000, replay one with make sim SEED=<seed>,
# or check a planted bug is caught with make sim SEEDS=300 MUTATION=read-without-quorum
SEEDS ?= 200
DURATION ?= 10000
sim: out/test/.built
	$(JAVA) -ea -Dsim.seeds=$(SEEDS) -Dsim.duration=$(DURATION) $(if $(SEED),-Dseed=$(SEED)) \
		$(if $(MUTATION),-Draftkv.mutation=$(MUTATION)) -cp out/main:out/test raftkv.sim.SimRunner

# Mutation testing: each planted protocol bug must be caught by the simulator, or the target fails.
# The runner's exit status is kept before its output is filtered: a pipeline's status is its last command's, so
# piping it through grep and sed made the target pass, CI included, with a mutation NOT caught.
mutations: out/test/.built
	@status=0; for m in read-without-quorum:300 ack-before-sync:300 no-election-restriction:300 skip-dir-fsync:300 \
			skip-sst-fsync:300 commit-old-term:20000; do \
		out=$$($(JAVA) -Draftkv.mutation=$${m%:*} -Dsim.seeds=$${m#*:} -cp out/main:out/test raftkv.sim.SimRunner \
			2>/dev/null) || status=1; \
		echo "$$out" | grep -E "mutation (caught|NOT)" | sed "s/^/$${m%:*}: /"; done; exit $$status

bench: out/main/.built
	$(JAVA) -cp out/main raftkv.tools.Bench 5 64 10
	$(JAVA) -cp out/main raftkv.tools.Bench 5 1 10
	$(JAVA) -Draftkv.groupCommit=false -cp out/main raftkv.tools.Bench 5 64 10

lsm-bench: out/main/.built
	$(JAVA) -cp out/main raftkv.tools.LsmBench 1000000 100 200000

jar: out/main/.built
	jar --create --file raftkv.jar --main-class raftkv.kv.KvServer -C out/main .

clean:
	rm -rf out raftkv.jar data
