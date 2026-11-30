LOCAL_PATH := $(call my-dir)

include $(CLEAR_VARS)
LOCAL_MODULE := uscreen_color
LOCAL_SRC_FILES := oled_dataspace.c
LOCAL_LDLIBS := -landroid -ldl
include $(BUILD_SHARED_LIBRARY)
