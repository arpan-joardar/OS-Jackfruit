obj-m += monitor.o

KDIR := /lib/modules/$(shell uname -r)/build
KBUILD_DIR := /tmp/os-jackfruit-kbuild-src
empty :=
space := $(empty) $(empty)
HAS_SPACE_IN_DIR := $(findstring $(space),$(CURDIR))
# If you want host-built workload binaries to run directly inside an Alpine
# rootfs, you can override this with WORKLOAD_LDFLAGS=-static when your
# toolchain supports it.
WORKLOAD_LDFLAGS ?= -static

USER_TARGETS := engine memory_hog cpu_hog io_pulse

all: $(USER_TARGETS) module

ci: WORKLOAD_LDFLAGS =
ci: $(USER_TARGETS)

module: monitor.ko

engine: engine.c monitor_ioctl.h
	gcc -O2 -Wall -Wextra -o engine engine.c -lpthread

memory_hog: memory_hog.c
	gcc -O2 -Wall $(WORKLOAD_LDFLAGS) -o memory_hog memory_hog.c

cpu_hog: cpu_hog.c
	gcc -O2 -Wall $(WORKLOAD_LDFLAGS) -o cpu_hog cpu_hog.c

io_pulse: io_pulse.c
	gcc -O2 -Wall $(WORKLOAD_LDFLAGS) -o io_pulse io_pulse.c

monitor.ko: FORCE monitor.c monitor_ioctl.h
ifneq ($(HAS_SPACE_IN_DIR),)
	rm -rf "$(KBUILD_DIR)"
	mkdir -p "$(KBUILD_DIR)"
	cp monitor.c monitor_ioctl.h "$(KBUILD_DIR)/"
	printf 'obj-m += monitor.o\n' > "$(KBUILD_DIR)/Makefile"
	$(MAKE) -C $(KDIR) M=$(KBUILD_DIR) modules
	cp "$(KBUILD_DIR)/monitor.ko" ./monitor.ko
	test ! -f "$(KBUILD_DIR)/Module.symvers" || cp "$(KBUILD_DIR)/Module.symvers" ./Module.symvers
	test ! -f "$(KBUILD_DIR)/modules.order" || cp "$(KBUILD_DIR)/modules.order" ./modules.order
else
	$(MAKE) -C $(KDIR) M="$(CURDIR)" modules
endif

clean:
ifneq ($(HAS_SPACE_IN_DIR),)
	rm -f $(USER_TARGETS) *.o *.mod *.mod.c *.symvers *.order
	rm -f *.log
	rm -rf logs
	rm -f /tmp/mini_runtime.sock
	rm -rf "$(KBUILD_DIR)"
else
	if [ -d "$(KDIR)" ]; then $(MAKE) -C $(KDIR) M="$(CURDIR)" clean; fi
	rm -f $(USER_TARGETS) *.o *.mod *.mod.c *.symvers *.order
	rm -f *.log
	rm -rf logs
	rm -f /tmp/mini_runtime.sock
endif

.PHONY: all ci module clean FORCE
