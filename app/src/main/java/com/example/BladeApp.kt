package com.example

import android.app.Application
import android.net.Uri
import androidx.annotation.OptIn
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.core.content.ContextCompat
import androidx.media3.common.util.UnstableApi
import androidx.media3.database.StandaloneDatabaseProvider
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.DefaultHttpDataSource
import androidx.media3.datasource.cache.CacheDataSource
import androidx.media3.datasource.cache.CacheWriter
import androidx.media3.datasource.cache.LeastRecentlyUsedCacheEvictor
import androidx.media3.datasource.cache.SimpleCache
import com.example.core.media.BladeVideoPlayerPool
import com.example.core.network.NetworkConnectivityObserver
import com.example.data.local.AppPreferences
import com.example.data.remote.SupabaseClient
import com.example.data.repository.BladeRepository
import com.google.common.util.concurrent.ListenableFuture
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors

class BladeApp : Application() {

    lateinit var preferences: AppPreferences
        private set

    lateinit var connectivityObserver: NetworkConnectivityObserver
        private set

    lateinit var repository: BladeRepository
        private set

    private val prefetchExecutor = Executors.newFixedThreadPool(3)
    private val prefetchedBytesByUrl = ConcurrentHashMap<String, Long>()

    @OptIn(UnstableApi::class)
    val mediaCache: SimpleCache? by lazy {
        runCatching {
            val cacheDir = File(cacheDir, "blade_media_cache")
            val evictor = LeastRecentlyUsedCacheEvictor(250L * 1024L * 1024L)
            SimpleCache(cacheDir, evictor, StandaloneDatabaseProvider(this))
        }.getOrNull()
    }

    @OptIn(UnstableApi::class)
    val videoPlayerPool: BladeVideoPlayerPool by lazy {
        BladeVideoPlayerPool(applicationContext, mediaCache)
    }

    @Volatile
    var prewarmedCameraProvider: ProcessCameraProvider? = null
        private set

    @Volatile
    private var cameraProviderFuture: ListenableFuture<ProcessCameraProvider>? = null

    fun getOrWarmCameraProviderFuture(): ListenableFuture<ProcessCameraProvider> {
        cameraProviderFuture?.let { return it }
        val future = ProcessCameraProvider.getInstance(applicationContext)
        cameraProviderFuture = future
        future.addListener(
            { runCatching { prewarmedCameraProvider = future.get() } },
            ContextCompat.getMainExecutor(applicationContext)
        )
        return future
    }

    fun prefetchVideoFeedWindow(urls: List<String>, currentIndex: Int) {
        if (urls.isEmpty() || !connectivityObserver.isOnline.value) return
        val prioritizedTargets = listOf(
            (currentIndex + 1) to (2_048L * 1024L),
            (currentIndex + 2) to (1_536L * 1024L),
            (currentIndex + 3) to (1_024L * 1024L),
            (currentIndex - 1) to (1_024L * 1024L)
        )
        for ((idx, bytes) in prioritizedTargets) {
            val targetUrl = urls.getOrNull(idx)
            if (!targetUrl.isNullOrBlank()) {
                prefetchVideoHead(targetUrl, bytes)
            }
        }
    }

    fun prefetchVideoHead(url: String) {
        prefetchVideoHead(url = url, bytesToPrefetch = 1_536L * 1024L)
    }

    @OptIn(UnstableApi::class)
    fun prefetchVideoHead(url: String, bytesToPrefetch: Long) {
        val cleanUrl = url.trim()
        if (!cleanUrl.startsWith("http", ignoreCase = true)) return
        if (!connectivityObserver.isOnline.value) return
        val cache = mediaCache ?: return
        val targetBytes = bytesToPrefetch.coerceIn(512L * 1024L, 4_096L * 1024L)
        val previous = prefetchedBytesByUrl[cleanUrl] ?: 0L
        if (previous >= targetBytes) return
        prefetchedBytesByUrl[cleanUrl] = targetBytes
        prefetchExecutor.execute {
            runCatching {
                val upstreamFactory = DefaultHttpDataSource.Factory()
                    .setConnectTimeoutMs(8_000)
                    .setReadTimeoutMs(8_000)
                    .setAllowCrossProtocolRedirects(true)
                val cacheDataSource = CacheDataSource.Factory()
                    .setCache(cache)
                    .setUpstreamDataSourceFactory(upstreamFactory)
                    .createDataSource()
                val dataSpec = DataSpec.Builder()
                    .setUri(Uri.parse(cleanUrl))
                    .setPosition(0L)
                    .setLength(targetBytes)
                    .build()
                CacheWriter(cacheDataSource, dataSpec, null, null).cache()
            }.onFailure {
                prefetchedBytesByUrl.remove(cleanUrl, targetBytes)
            }
        }
    }

    override fun onCreate() {
        super.onCreate()
        preferences = AppPreferences(applicationContext)
        connectivityObserver = NetworkConnectivityObserver(applicationContext)
        val client = SupabaseClient(preferences)
        repository = BladeRepository(
            preferences = preferences,
            client = client,
            isOnlineFlow = connectivityObserver.isOnline,
            onPrefetchVideo = ::prefetchVideoHead
        )
        prefetchExecutor.execute { mediaCache }
    }

    @OptIn(UnstableApi::class)
    override fun onTrimMemory(level: Int) {
        super.onTrimMemory(level)
        @Suppress("DEPRECATION")
        if (level >= TRIM_MEMORY_UI_HIDDEN) {
            videoPlayerPool.releaseAll()
        }
    }
}
