#include <android/native_window_jni.h>
#include <dlfcn.h>
#include <stdint.h>

JNIEXPORT jboolean JNICALL
Java_com_uscreen_OledDataSpace_setBuffersDataSpace(JNIEnv *env, jclass cls,
                                                   jobject surface, jint data_space) {
    (void)cls;
    // This setter is available from API 28. Keep the APK installable on API 27.
    typedef int32_t (*SetDataSpace)(ANativeWindow *, int32_t);
    void *library = dlopen("libnativewindow.so", RTLD_NOW | RTLD_LOCAL);
    if (!library) return JNI_FALSE;
    SetDataSpace set_data_space = (SetDataSpace)dlsym(library, "ANativeWindow_setBuffersDataSpace");
    ANativeWindow *window = ANativeWindow_fromSurface(env, surface);
    int32_t result = -1;
    if (window) {
        if (set_data_space) result = set_data_space(window, data_space);
        ANativeWindow_release(window);
    }
    dlclose(library);
    return result == 0 ? JNI_TRUE : JNI_FALSE;
}
