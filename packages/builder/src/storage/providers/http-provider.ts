import { Buffer } from 'node:buffer'
import path from 'node:path'

import { SUPPORTED_FORMATS } from '../../constants/index.js'
import { backoffDelay, sleep } from '../../lib/backoff.js'
import { Semaphore } from '../../lib/semaphore.js'
import { logger } from '../../logger/index.js'
import type {
  ProgressCallback,
  StorageObject,
  StorageProvider,
} from '../interfaces'

// HTTP 存储配置接口
export interface HttpConfig {
  provider: 'http'
  baseUrl: string
  prefix?: string
  excludeRegex?: string
  maxFileLimit?: number
  // Network tuning (optional)
  requestTimeoutMs?: number
  idleTimeoutMs?: number
  totalTimeoutMs?: number
  maxAttempts?: number
  // Download concurrency limiter within a single process/worker
  downloadConcurrency?: number
}

// 解析 HTML 目录列表中的文件信息
function parseHtmlDirectoryListing(html: string): StorageObject[] {
  const files: StorageObject[] = []

  // 使用正则表达式提取表格行中的文件信息
  const rowRegex =
    /<tr><td><a href="[^"]+">([^<]+)<\/a><\/td><td>(\d+) bytes<\/td><\/tr>/g
  let match

  while ((match = rowRegex.exec(html)) !== null) {
    const filename = match[1]
    const sizeStr = match[2]
    const size = Number.parseInt(sizeStr, 10)

    // 跳过隐藏文件和目录
    if (filename.startsWith('.') || filename.endsWith('/')) {
      continue
    }

    // 检查是否为支持的图片格式
    const ext = path.extname(filename).toLowerCase()
    if (SUPPORTED_FORMATS.has(ext)) {
      files.push({
        key: filename,
        // 从 HTML 目录列表中提取文件大小
        size,
        lastModified: new Date(),
        etag: undefined,
      })
    }
  }

  return files
}

export class HttpStorageProvider implements StorageProvider {
  private config: HttpConfig
  private limiter: Semaphore

  constructor(config: HttpConfig) {
    this.config = config
    this.limiter = new Semaphore(this.config.downloadConcurrency ?? 16)
  }

  async getFile(key: string): Promise<Buffer | null> {
    return await this.limiter.run(async () => {
      const maxAttempts = this.config.maxAttempts ?? 3
      const totalTimeoutMs = this.config.totalTimeoutMs ?? 60_000
      const idleTimeoutMs = this.config.idleTimeoutMs ?? 10_000

      for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        const startTime = Date.now()
        const controller = new AbortController()
        const totalTimer = setTimeout(() => controller.abort(), totalTimeoutMs)
        let idleTimer: NodeJS.Timeout | null = null
        let firstByteAt: number | null = null

        try {
          logger.s3.info(`下载开始：${key} (attempt ${attempt}/${maxAttempts})`)

          const url = this.generatePublicUrl(key)

          const response = await fetch(url, {
            signal: controller.signal,
          })

          if (!response.ok) {
            logger.s3.error(
              `HTTP 请求失败：${key} (${response.status} ${response.statusText})`,
            )
            return null
          }

          if (!response.body) {
            logger.s3.error(`HTTP 响应中没有 Body: ${key}`)
            return null
          }

          // 以流方式读取并监控首字节与空闲超时
          const chunks: Uint8Array[] = []
          const stream = response.body as ReadableStream<Uint8Array>
          const reader = stream.getReader()

          const resetIdle = () => {
            if (idleTimer) clearTimeout(idleTimer)
            idleTimer = setTimeout(() => {
              controller.abort()
            }, idleTimeoutMs)
          }

          resetIdle()

          const readStream = async () => {
            while (true) {
              const { done, value } = await reader.read()
              if (done) break

              if (!firstByteAt) firstByteAt = Date.now()
              chunks.push(value)
              resetIdle()
            }
          }

          await readStream()

          if (idleTimer) clearTimeout(idleTimer)
          const buffer = Buffer.concat(chunks)

          const duration = Date.now() - startTime
          const ttfb = firstByteAt ? firstByteAt - startTime : duration
          const sizeKB = Math.round(buffer.length / 1024)
          logger.s3.success(
            `下载完成：${key} (${sizeKB}KB, ${duration}ms, TTFB ${ttfb}ms, attempt ${attempt})`,
          )
          clearTimeout(totalTimer)
          return buffer
        } catch (error) {
          const elapsed = Date.now() - startTime
          logger.s3.warn(
            `下载失败：${key} (attempt ${attempt}/${maxAttempts}, ${elapsed}ms)`,
            error,
          )
          clearTimeout(totalTimer)

          if (attempt < maxAttempts) {
            const delay = backoffDelay(attempt)
            logger.s3.info(`等待 ${delay}ms 后重试：${key}`)
            await sleep(delay)
            continue
          }
          logger.s3.error(`下载最终失败：${key}`)
          return null
        }
      }

      return null
    })
  }

  async listImages(): Promise<StorageObject[]> {
    try {
      const url = this.config.baseUrl
      const response = await fetch(url)

      if (!response.ok) {
        logger.s3.error(
          `获取文件列表失败：${response.status} ${response.statusText}`,
        )
        return []
      }

      const html = await response.text()
      const objects = parseHtmlDirectoryListing(html)
      const excludeRegex = this.config.excludeRegex
        ? new RegExp(this.config.excludeRegex)
        : null

      // 过滤出图片文件
      const imageObjects = objects.filter((obj) => {
        if (!obj.key) return false
        if (excludeRegex && excludeRegex.test(obj.key)) return false
        return true
      })

      return imageObjects
    } catch (error) {
      logger.s3.error('获取文件列表时发生错误：', error)
      return []
    }
  }

  async listAllFiles(
    _progressCallback?: ProgressCallback,
  ): Promise<StorageObject[]> {
    try {
      const url = this.config.baseUrl
      const response = await fetch(url)

      if (!response.ok) {
        logger.s3.error(
          `获取所有文件列表失败：${response.status} ${response.statusText}`,
        )
        return []
      }

      const html = await response.text()
      const objects = parseHtmlDirectoryListing(html)

      return objects
    } catch (error) {
      logger.s3.error('获取所有文件列表时发生错误：', error)
      return []
    }
  }

  generatePublicUrl(key: string): string {
    const baseUrl = this.config.baseUrl.replace(/\/$/, '') // 移除末尾的斜杠
    return `${baseUrl}/${key}`
  }

  detectLivePhotos(allObjects: StorageObject[]): Map<string, StorageObject> {
    const livePhotoMap = new Map<string, StorageObject>() // image key -> video object

    // 按目录和基础文件名分组所有文件
    const fileGroups = new Map<string, StorageObject[]>()

    for (const obj of allObjects) {
      if (!obj.key) continue

      const dir = path.dirname(obj.key)
      const basename = path.basename(obj.key, path.extname(obj.key))
      const groupKey = `${dir}/${basename}`

      if (!fileGroups.has(groupKey)) {
        fileGroups.set(groupKey, [])
      }
      fileGroups.get(groupKey)!.push(obj)
    }

    // 在每个分组中寻找图片 + 视频配对
    for (const files of fileGroups.values()) {
      let imageFile: StorageObject | null = null
      let videoFile: StorageObject | null = null

      for (const file of files) {
        if (!file.key) continue

        const ext = path.extname(file.key).toLowerCase()

        // 检查是否为支持的图片格式
        if (SUPPORTED_FORMATS.has(ext)) {
          imageFile = file
        }
        // 检查是否为 .mov 视频文件
        else if (ext === '.mov') {
          videoFile = file
        }
      }

      // 如果找到配对，记录为 live photo
      if (imageFile && videoFile && imageFile.key) {
        livePhotoMap.set(imageFile.key, videoFile)
      }
    }

    return livePhotoMap
  }
}
