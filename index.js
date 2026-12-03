// dsh-output-guard 2.1（2026-11-29）
//
// 1) 净化：模型偶尔把工具调用标记（`</…DSML… invoke>`）当正文吐出来。
// 2) 重说：整条只剩标记时，自动再请求一次（默认 1 次），把第二次的正文放出来。
//
// 2.1 修了独立回归测试暴露的四个问题：
//   F1 标记被拆到两个 delta 里会漏剥 -> 跨 chunk 尾缓冲
//   F2 重试成功却补一句误报提示 -> 提示只在最终失败时给
//   F3 retries>1 不生效 / F4 耗尽日志写不到 -> 重试循环重写
//
// 日志：$DSH_HOME/logs/output-guard.log（剥离）
//      $DSH_HOME/logs/empty-reply.log（整条为空 / 重试 / 耗尽）

import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

// v2.2（2026-11-30）：除了 DSML 标记，也认裸的 </invoke> 、</calls> 、</parameter> 等残片，
// 以及全角竖线变体；裸标签只在整个尖括号结构里出现，不会误伤正文。
const MARK = /<\/?(?:[^>\n]{0,24}DSML[^>\n]{0,48}|(?:antml:)?(?:invoke|calls|parameter|function_calls|function_results))\s*>/gi
const NOTICE = '（这一条是坏格式，已自动重说）'
const TAIL_MAX = 160 // 可能被拆开的标记，最长也就几十字符；留够余量

function logDir() {
  const home = process.env.DSH_HOME || path.join(os.homedir(), '.dsh')
  const dir = path.join(home, 'logs')
  fs.mkdirSync(dir, { recursive: true })
  return dir
}

function log(line, file = 'output-guard.log') {
  try {
    fs.appendFileSync(path.join(logDir(), file), '[' + new Date().toISOString() + '] ' + line + '\n', 'utf8')
  } catch {}
}

/** 单块文本剥离（日志里记一笔） */
function stripText(text) {
  if (typeof text !== 'string' || !text) return text
  const after = text.replace(MARK, '')
  if (after !== text) {
    log('stripped ' + (text.length - after.length) + ' chars: ' + text.slice(0, 80).replace(/\s+/g, ' '))
  }
  return after
}

/** 流式剥离：会留一小截尾巴，防止标记被拆在两个 delta 之间 */
function makeStreamStripper() {
  let pending = ''
  return {
    push(text) {
      if (typeof text !== 'string' || !text) return ''
      pending += text
      let cut = pending.length
      const lt = pending.lastIndexOf('<')
      if (lt >= 0 && pending.length - lt <= TAIL_MAX) {
        const tail = pending.slice(lt)
        if (!tail.includes('>')) cut = lt // 可能是半个标记，先留着
      }
      const head = pending.slice(0, cut)
      pending = pending.slice(cut)
      return stripText(head)
    },
    flush() {
      if (!pending) return ''
      const rest = stripText(pending)
      pending = ''
      return rest
    },
  }
}

function hasReal(text) {
  return typeof text === 'string' && text.trim() !== ''
}

/** 把一次流剥干净放出去，并记下“这一遍有没有真话” */
async function* relay(iterable, state) {
  const stripper = makeStreamStripper()
  for await (const chunk of iterable) {
    try {
      if (chunk?.type === 'text-delta' && typeof chunk.text === 'string') {
        const after = stripper.push(chunk.text)
        if (hasReal(after)) {
          state.real = true
          yield after === chunk.text ? chunk : { ...chunk, text: after }
        } else if (chunk.text.trim()) {
          state.markers += 1
        } else {
          // 只有空白或全空：丢弃，不算“说了话”
        }
        continue
      }
      if (chunk?.type === 'block-end' && chunk.block && typeof chunk.block.text === 'string') {
        const rest = stripper.flush()
        const original = chunk.block.text
        const cleaned = (hasReal(rest) ? rest : '') + stripText(original)
        if (hasReal(cleaned)) {
          state.real = true
          const same = cleaned === original && !hasReal(rest)
          yield same ? chunk : { ...chunk, block: { ...chunk.block, text: cleaned } }
        } else if (original.trim()) {
          state.markers += 1
        } else {
          // 空块原样透传
          yield chunk
        }
        continue
      }
    } catch (error) {
      log('guard error: ' + (error && error.message ? error.message : error))
    }
    yield chunk
  }
  const tail = stripper.flush()
  if (hasReal(tail)) {
    state.real = true
    yield { type: 'text-delta', text: tail }
  }
}

export async function* guard(next, opts = {}) {
  const retries = Math.max(0, Number(opts.retries ?? 1))
  let attempt = 0
  while (true) {
    const state = { real: false, markers: 0 }
    try {
      yield* relay(next(), state)
    } catch (error) {
      // 上游抛错：原样交给调用方，不吞
      throw error
    }
    if (state.real || state.markers === 0) return
    if (attempt >= retries) {
      log('markers only, retries exhausted (attempts=' + (attempt + 1) + ', markers=' + state.markers + ')', 'empty-reply.log')
      yield { type: 'text-delta', text: NOTICE }
      return
    }
    attempt += 1
    log('markers only -> retry #' + attempt + ' (markers=' + state.markers + ')', 'empty-reply.log')
  }
}

export const name = 'dsh-output-guard'

export function apply(ctx) {
  ctx.on('llm/stream', (_options, next) => guard(next))
}
