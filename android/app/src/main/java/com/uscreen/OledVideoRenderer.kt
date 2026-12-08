package com.uscreen

import android.annotation.SuppressLint
import android.graphics.SurfaceTexture
import android.hardware.DataSpace
import android.opengl.EGL14.*
import android.opengl.EGLConfig
import android.opengl.EGLExt
import android.opengl.GLES11Ext.GL_TEXTURE_EXTERNAL_OES
import android.opengl.GLES20.*
import android.os.Build
import android.os.Handler
import android.os.HandlerThread
import android.util.Log
import android.view.Surface
import androidx.annotation.Keep
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.android.asCoroutineDispatcher
import kotlinx.coroutines.withContext
import java.nio.ByteBuffer
import java.nio.ByteOrder

internal data class VideoSurfaceSize(val width: Int, val height: Int) {
    fun matchesViewport(width: Int, height: Int): Boolean =
        width > 0 && height > 0 && width == this.width && height == this.height
}

/** Samples only decoded frames posted by MediaCodec. The window belongs to SurfaceView. */
internal class OledVideoRenderer(
    private val window: Surface,
    private val windowSize: () -> VideoSurfaceSize?,
    private val onFailure: (Exception) -> Unit,
) {
    fun interface PresentationListener {
        fun onPresented(timestamp: Long)
    }

    private val thread = HandlerThread("uscreen-oled").apply { start() }
    private val handler = Handler(thread.looper)
    private val dispatcher = handler.asCoroutineDispatcher()
    @Volatile var onPresented: PresentationListener? = null

    // The following resources are used exclusively on the EGL thread.
    private var display = EGL_NO_DISPLAY
    private var context = EGL_NO_CONTEXT
    private var target = EGL_NO_SURFACE
    private var eglInitialized = false
    private var texture: SurfaceTexture? = null
    private var decoderSurface: Surface? = null
    private var painting = true
    private var lastTimestamp = Long.MIN_VALUE
    private var matrixUniform = 0
    private var viewportWidth = 0
    private var viewportHeight = 0
    private var bufferDataSpace = -1
    private val transform = FloatArray(16)
    private val uploadedTransform = FloatArray(16)
    private var transformUploaded = false
    private val size = IntArray(2)
    private val vertices = ByteBuffer.allocateDirect(16 * Float.SIZE_BYTES)
        .order(ByteOrder.nativeOrder()).asFloatBuffer().apply {
            put(floatArrayOf(
                -1f, -1f, 0f, 0f,
                 1f, -1f, 1f, 0f,
                -1f,  1f, 0f, 1f,
                 1f,  1f, 1f, 1f,
            ))
            position(0)
        }

    suspend fun start(): Surface = withContext(dispatcher) {
        display = eglGetDisplay(EGL_DEFAULT_DISPLAY)
        // Android 6 requires both output arrays, even when the version is unused.
        val major = IntArray(1)
        val minor = IntArray(1)
        check(display != EGL_NO_DISPLAY && eglInitialize(display, major, 0, minor, 0)) { "Could not initialize EGL" }
        eglInitialized = true
        val options = intArrayOf(
            EGL_SURFACE_TYPE, EGL_WINDOW_BIT, EGL_RENDERABLE_TYPE, EGL_OPENGL_ES2_BIT,
            EGL_RED_SIZE, 8, EGL_GREEN_SIZE, 8, EGL_BLUE_SIZE, 8, EGL_NONE,
        )
        val configs = arrayOfNulls<EGLConfig>(1)
        val count = IntArray(1)
        check(eglChooseConfig(display, options, 0, configs, 0, 1, count, 0) && count[0] > 0) {
            "No 8-bit EGL window configuration"
        }
        val config = checkNotNull(configs[0])
        context = eglCreateContext(display, config, EGL_NO_CONTEXT,
            intArrayOf(EGL_CONTEXT_CLIENT_VERSION, 2, EGL_NONE), 0)
        check(context != EGL_NO_CONTEXT) { "Could not create GLES context" }
        target = eglCreateWindowSurface(display, config, window, intArrayOf(EGL_NONE), 0)
        check(target != EGL_NO_SURFACE && eglMakeCurrent(display, target, target, context)) {
            "Could not bind the OLED renderer to the display surface"
        }

        val textures = IntArray(1)
        glGenTextures(1, textures, 0)
        glActiveTexture(GL_TEXTURE0)
        glBindTexture(GL_TEXTURE_EXTERNAL_OES, textures[0])
        glTexParameteri(GL_TEXTURE_EXTERNAL_OES, GL_TEXTURE_MIN_FILTER, GL_LINEAR)
        glTexParameteri(GL_TEXTURE_EXTERNAL_OES, GL_TEXTURE_MAG_FILTER, GL_LINEAR)
        glTexParameteri(GL_TEXTURE_EXTERNAL_OES, GL_TEXTURE_WRAP_S, GL_CLAMP_TO_EDGE)
        glTexParameteri(GL_TEXTURE_EXTERNAL_OES, GL_TEXTURE_WRAP_T, GL_CLAMP_TO_EDGE)
        glDisable(GL_DITHER)

        val program = linkProgram()
        glUseProgram(program)
        glUniform1i(glGetUniformLocation(program, "video"), 0)
        matrixUniform = glGetUniformLocation(program, "transform")
        transformUploaded = false
        val position = glGetAttribLocation(program, "position")
        val uv = glGetAttribLocation(program, "uv")
        glEnableVertexAttribArray(position)
        glEnableVertexAttribArray(uv)
        glVertexAttribPointer(position, 2, GL_FLOAT, false, 4 * Float.SIZE_BYTES, vertices.position(0))
        glVertexAttribPointer(uv, 2, GL_FLOAT, false, 4 * Float.SIZE_BYTES, vertices.position(2))
        check(glGetError() == GL_NO_ERROR) { "Could not configure the OLED shader" }

        val frames = SurfaceTexture(textures[0])
        texture = frames
        frames.setOnFrameAvailableListener(::draw, handler)
        Surface(frames).also { decoderSurface = it }
    }

    private fun draw(frames: SurfaceTexture) {
        if (!painting) return
        try {
            frames.updateTexImage()
            val timestamp = frames.timestamp
            if (timestamp == lastTimestamp) return
            // EGL can still expose the old buffer immediately after a resize.
            // Reuse a viewport only when it agrees with the window callback.
            if (windowSize()?.matchesViewport(viewportWidth, viewportHeight) != true) {
                check(eglQuerySurface(display, target, EGL_WIDTH, size, 0) &&
                    eglQuerySurface(display, target, EGL_HEIGHT, size, 1)) { "Could not read OLED surface geometry" }
                if (size[0] <= 0 || size[1] <= 0) return
                if (viewportWidth != size[0] || viewportHeight != size[1]) {
                    viewportWidth = size[0]
                    viewportHeight = size[1]
                    glViewport(0, 0, viewportWidth, viewportHeight)
                }
            }
            setOutputDataSpace(frames)
            frames.getTransformMatrix(transform)
            // Read every buffer's transform so crop and orientation changes
            // take effect immediately without rewriting a stable GL uniform.
            if (!transformUploaded || !uploadedTransform.contentEquals(transform)) {
                glUniformMatrix4fv(matrixUniform, 1, false, transform, 0)
                transform.copyInto(uploadedTransform)
                transformUploaded = true
            }
            glDrawArrays(GL_TRIANGLE_STRIP, 0, 4)
            EGLExt.eglPresentationTimeANDROID(display, target, System.nanoTime())
            check(eglSwapBuffers(display, target)) { "Could not queue the OLED frame on the display" }
            lastTimestamp = timestamp
            onPresented?.onPresented(timestamp)
        } catch (error: Exception) {
            painting = false
            onFailure(error)
        }
    }

    @SuppressLint("InlinedApi") // Constants are stable bits. Reading the texture tag needs API 33.
    private fun setOutputDataSpace(frames: SurfaceTexture) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.P) return
        val source = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) frames.dataSpace else 0
        // SamplerExternalOES has already expanded the decoder's limited-range
        // YUV, so the EGL window contains full-range RGB. Preserve the primaries
        // and transfer function for the device's own compositor.
        val rgb = if (source == DataSpace.DATASPACE_UNKNOWN ||
            DataSpace.getStandard(source) == DataSpace.STANDARD_UNSPECIFIED
        ) {
            DataSpace.STANDARD_BT709 or DataSpace.TRANSFER_SMPTE_170M or DataSpace.RANGE_FULL
        } else {
            (source and DataSpace.getRange(source).inv()) or DataSpace.RANGE_FULL
        }
        if (rgb == bufferDataSpace) return
        bufferDataSpace = rgb
        if (!OledDataSpace.setBuffersDataSpace(window, rgb)) {
            Log.w(VideoReceiver.TAG, "Could not apply the OLED RGB dataspace to the display window")
        }
    }

    /** Disconnect from the window before MediaCodec can take ownership of it again. */
    suspend fun close() = withContext(NonCancellable + dispatcher) {
        painting = false
        onPresented = null
        try {
            texture?.setOnFrameAvailableListener(null)
            decoderSurface?.release()
            texture?.release()
        } finally {
            if (eglInitialized) {
                eglMakeCurrent(display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT)
                if (target != EGL_NO_SURFACE) eglDestroySurface(display, target)
                if (context != EGL_NO_CONTEXT) eglDestroyContext(display, context)
                eglTerminate(display)
                eglReleaseThread()
            }
            thread.quitSafely()
        }
    }

    private fun linkProgram(): Int {
        val program = glCreateProgram()
        val vertex = compile(GL_VERTEX_SHADER, VERTEX_SHADER)
        val fragment = compile(GL_FRAGMENT_SHADER, FRAGMENT_SHADER)
        glAttachShader(program, vertex)
        glAttachShader(program, fragment)
        glLinkProgram(program)
        glDeleteShader(vertex)
        glDeleteShader(fragment)
        val status = IntArray(1)
        glGetProgramiv(program, GL_LINK_STATUS, status, 0)
        check(status[0] == GL_TRUE) { glGetProgramInfoLog(program) }
        return program
    }

    private fun compile(type: Int, source: String): Int {
        val shader = glCreateShader(type)
        glShaderSource(shader, source)
        glCompileShader(shader)
        val status = IntArray(1)
        glGetShaderiv(shader, GL_COMPILE_STATUS, status, 0)
        check(status[0] == GL_TRUE) { glGetShaderInfoLog(shader) }
        return shader
    }

    private companion object {
        // Compare displayed SDR RGB rather than luma. A dark, saturated colour
        // with even one channel above the cutoff keeps its original value.
        const val NEAR_BLACK_THRESHOLD = 12
        const val VERTEX_SHADER = """
            attribute vec2 position;
            attribute vec2 uv;
            uniform mat4 transform;
            varying mediump vec2 sampleUv;
            void main() {
                gl_Position = vec4(position, 0.0, 1.0);
                sampleUv = (transform * vec4(uv, 0.0, 1.0)).xy;
            }
        """
        const val FRAGMENT_SHADER = """
            #extension GL_OES_EGL_image_external : require
            precision mediump float;
            varying mediump vec2 sampleUv;
            uniform samplerExternalOES video;
            void main() {
                vec3 rgb = texture2D(video, sampleUv).rgb;
                float brightest = max(rgb.r, max(rgb.g, rgb.b));
                // Compare at the boundary between the 8-bit values 11 and 12.
                float cutoff = (${NEAR_BLACK_THRESHOLD}.0 - 0.5) / 255.0;
                gl_FragColor = vec4(brightest < cutoff ? vec3(0.0) : rgb, 1.0);
            }
        """
    }
}

@Keep
private object OledDataSpace {
    init { System.loadLibrary("uscreen_color") }

    @JvmStatic external fun setBuffersDataSpace(window: Surface, dataSpace: Int): Boolean
}
