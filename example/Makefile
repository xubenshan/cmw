# 编译器和选项
CC      := g++
CFLAGS  := -std=c++14 
DEBUG   := -g 
FASTDDS_PREFIX ?= /opt/ros/jazzy
INCLUDE := -I$(FASTDDS_PREFIX)/include/fastrtps \
           -I$(FASTDDS_PREFIX)/include/fastcdr \
           -I$(FASTDDS_PREFIX)/include/foonathan_memory \
           -I$(FASTDDS_PREFIX)/include \
           -I../../ \
           -I../thirdparty/

ThirdPartyLibPath := -L$(FASTDDS_PREFIX)/lib \
                     -Wl,-rpath,$(FASTDDS_PREFIX)/lib

ThirdPartyLib := -lfastrtps -lfastcdr -lfoonathan_memory-0.7.3 \
                 -lpthread -luuid -lrt -latomic -lgtest -ldl

# 可执行文件列表
EXECUTABLES := test_writer test_reader test_serialize test_node_manager \
              test_channel_manager test_topology_manager test_publisher \
              test_subscriber test_log test_getenv test_croutine test_scheduler \
              test_task test_blocker test_class_loader test_node \
              test_publisher_subscriber

# 找出源文件
SRCS := $(shell find ../* -type f | grep '\.cpp' | grep -v './test.*\.cpp')
ARCH := $(shell uname -m)
ifeq ($(ARCH),aarch64)
  ASMS := ../croutine/swap_aarch64.S
else
  ASMS := ../croutine/swap_x86_64.S
endif
OBJS := $(patsubst %.cpp, %.o, $(SRCS)) $(patsubst %.S, %.o, $(ASMS))

.PHONY: all clean
all: $(EXECUTABLES)

# 编译规则
%.o: %.cpp
	$(CC) $(INCLUDE) $(CFLAGS) $(DEBUG) -c -o $@ $<

%.o: %.S
	$(CC) -c $< -o $@

# 生成可执行文件的规则
$(EXECUTABLES): %: $(OBJS) %.cpp
	$(CC) $(INCLUDE) $(CFLAGS) $(DEBUG) -rdynamic -o $@.out $^ $(ThirdPartyLibPath) $(ThirdPartyLib)

# 清理规则
clean:
	rm -rf *.out *.log $(OBJS)
