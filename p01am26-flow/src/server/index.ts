import { Hono } from 'hono';
import { serve } from '@hono/node-server';
import { createServer, getServerPort, reddit } from '@devvit/web/server';
// @ts-ignore
import rawConfig from './config.json';

type HarvestMode =
  | 'posts'
  | 'comments'
  | 'both'
  | 'post'
  | 'comment'
  | 'date_range'
  | 'verify_and_harvest';

type PostSort = 'hot' | 'top' | 'new' | 'rising';

interface ConfigPayload {
  targetSubreddit?: string;
  harvestMode?: string;
  targetPostId?: string | null;
  targetCommentId?: string | null;
  includeComments?: boolean;
  includeParentPost?: boolean;
  postSort?: PostSort;
  startDate?: string | null;
  endDate?: string | null;
  batchId?: string | null;
  batchPostIds?: string[];
  maxCommentsPerPost?: number;
}

const config = rawConfig as ConfigPayload;
const app: Hono = new Hono();

interface ExtractedPost {
  'post ID': string;
  'subreddit name': string;
  title: string;
  'body/self-text': string;
  author: string;
  'creation timestamp': number;
  'score/upvotes': number;
  'number of comments': number;
  'URL/permalink': string;
}

interface VerifiedPostRecord {
  post_id: string;
  full_id: string;
  subreddit: string;
  exists_on_reddit: 'TRUE' | 'REMOVED' | 'DELETED' | 'NOT_FOUND';
  live_title: string;
  live_body: string;
  live_author: string;
  live_score: number;
  live_num_comments: number;
  live_created_utc: number;
  live_permalink: string;
  comment_tree_status: 'NO_COMMENTS' | 'COMPLETE' | 'PARTIAL_CAPPED' | 'SKIPPED_DEAD';
  fetched_comment_count: number;
}

interface ExtractedComment {
  'comment ID': string;
  'parent post ID': string;
  'parent comment ID': string;
  subreddit: string;
  'comment text': string;
  author: string;
  timestamp: number;
  'score/upvotes': number;
  depth?: number;
  is_top_level?: boolean;
  role?: 'parent_comment' | 'target_comment' | 'child_comment';
}

const flushStdout = (ms: number = 15) => new Promise((resolve) => setTimeout(resolve, ms));

function normalizePostId(id: string): `t3_${string}` {
  const clean = id.trim().replace(/^t3_/, '');
  return `t3_${clean}`;
}

function normalizeCommentId(id: string): `t1_${string}` {
  const clean = id.trim().replace(/^t1_/, '');
  return `t1_${clean}`;
}

function stripPrefix(id: string): string {
  return id.trim().replace(/^t[13]_/, '');
}

function getTargetSubreddit(payload: ConfigPayload): string {
  const sub = payload.targetSubreddit || 'gaming';
  return sub.trim().toLowerCase().replace(/^r\//, '');
}

function getHarvestMode(payload: ConfigPayload): HarvestMode {
  const mode = payload.harvestMode?.trim().toLowerCase();
  if (
    mode === 'posts' ||
    mode === 'comments' ||
    mode === 'both' ||
    mode === 'post' ||
    mode === 'comment' ||
    mode === 'date_range' ||
    mode === 'verify_and_harvest'
  ) {
    return mode as HarvestMode;
  }
  return 'both';
}

function parseDateBounds(
  startStr: string | null,
  endStr: string | null
): { startMs: number; endMs: number } {
  const now = new Date();
  let startMs = 0;
  let endMs = now.getTime();

  if (startStr) {
    const s = startStr.includes('T') ? startStr : `${startStr}T00:00:00.000Z`;
    const parsed = Date.parse(s);
    if (!isNaN(parsed)) startMs = parsed;
  }

  if (endStr) {
    const e = endStr.includes('T') ? endStr : `${endStr}T23:59:59.999Z`;
    const parsed = Date.parse(e);
    if (!isNaN(parsed)) endMs = parsed;
  } else if (startStr) {
    const e = startStr.includes('T') ? startStr : `${startStr}T23:59:59.999Z`;
    const parsed = Date.parse(e);
    if (!isNaN(parsed)) endMs = parsed;
  }

  return { startMs, endMs };
}

function classifyLivePost(post: any): 'TRUE' | 'REMOVED' | 'DELETED' | 'NOT_FOUND' {
  if (!post || !post.id) return 'NOT_FOUND';

  const author = (post.authorName || '').trim().toLowerCase();
  const body = (post.body || '').trim().toLowerCase();
  const title = (post.title || '').trim().toLowerCase();
  const removedBy = (post.removedByCategory || post.removedBy || '').toString().trim().toLowerCase();

  if (removedBy.length > 0 || post.removed === true || post.spam === true) {
    return 'REMOVED';
  }
  if (body === '[removed]' || title === '[removed by reddit]' || title === '[removed by moderator]') {
    return 'REMOVED';
  }
  if (
    title === '[deleted by user]' ||
    (author === '[deleted]' && (body === '[deleted]' || body === ''))
  ) {
    return 'DELETED';
  }
  return 'TRUE';
}

async function harvestCompleteCommentTree(
  postId: `t3_${string}`,
  targetSubreddit: string,
  expectedCount: number,
  maxCommentsCap: number,
  isNearTimeout: () => boolean
): Promise<{ comments: ExtractedComment[]; status: 'COMPLETE' | 'PARTIAL_CAPPED' }> {
  const commentMap = new Map<string, any>();
  const expandedCommentIds = new Set<string>();
  const bfsQueue: any[] = [];
  let hitCap = false;

  const enqueueComment = (c: any) => {
    if (!c || !c.id) return;
    const cid = normalizeCommentId(c.id);
    if (!commentMap.has(cid)) {
      commentMap.set(cid, c);
      bfsQueue.push(c);
    }
  };

  // 1. Seed BFS queue with all top-level comments on the post
  if (!isNearTimeout()) {
    try {
      const topLevelBatch = await reddit
        .getComments({
          postId,
          limit: maxCommentsCap,
          pageSize: 100,
        })
        .all();

      for (const c of topLevelBatch) {
        enqueueComment(c);
      }
    } catch (err) {
      console.warn(`⚠️ Top-level comment listing error on ${postId}: ${err}`);
      hitCap = true;
    }
  }

  // 2. Breadth-First Search (BFS) across every nested sub-thread until every branch hits empty/null
  const REPLY_CONCURRENCY = 8;
  while (bfsQueue.length > 0 && commentMap.size < maxCommentsCap && !isNearTimeout()) {
    const wave: any[] = [];
    while (wave.length < REPLY_CONCURRENCY && bfsQueue.length > 0) {
      const candidate = bfsQueue.shift();
      if (!candidate || !candidate.id) continue;
      const cid = normalizeCommentId(candidate.id);
      if (!expandedCommentIds.has(cid)) {
        expandedCommentIds.add(cid);
        wave.push(candidate);
      }
    }

    if (wave.length === 0) break;

    const replyResults = await Promise.allSettled(
      wave.map(async (node) => {
        // Primary: traverse comment.replies listing directly
        if (node.replies && typeof node.replies.all === 'function') {
          const directReplies = await node.replies.all();
          if (directReplies && directReplies.length > 0) {
            return directReplies;
          }
        }
        // Fallback: query sub-thread via commentId option if replies listing wasn't pre-bound
        const cid = normalizeCommentId(node.id);
        return await reddit
          .getComments({
            postId,
            commentId: cid,
            limit: 500,
            pageSize: 100,
          })
          .all();
      })
    );

    for (const res of replyResults) {
      if (res.status === 'fulfilled' && Array.isArray(res.value)) {
        for (const child of res.value) {
          if (commentMap.size >= maxCommentsCap) {
            hitCap = true;
            break;
          }
          enqueueComment(child);
        }
      }
    }
  }

  if (bfsQueue.length > 0 || commentMap.size >= maxCommentsCap) {
    hitCap = true;
  }

  // 3. Orphan parent check: resolve any unhydrated parent t1_ pointers until hitting t3_ or null
  const attemptedParents = new Set<string>();
  let depthPasses = 0;
  const MAX_BRANCH_PASSES = 6;

  while (depthPasses < MAX_BRANCH_PASSES && !isNearTimeout()) {
    depthPasses++;
    const missingParentIds: `t1_${string}`[] = [];

    for (const c of commentMap.values()) {
      const parentId = (c.parentId || '').trim();
      if (parentId.startsWith('t1_')) {
        const normParent = normalizeCommentId(parentId);
        if (!commentMap.has(normParent) && !attemptedParents.has(normParent)) {
          attemptedParents.add(normParent);
          missingParentIds.push(normParent);
        }
      }
    }

    if (missingParentIds.length === 0) break;

    for (let i = 0; i < missingParentIds.length; i += 10) {
      if (isNearTimeout()) {
        hitCap = true;
        break;
      }
      const chunk = missingParentIds.slice(i, i + 10);
      const results = await Promise.allSettled(
        chunk.map((pid) => reddit.getCommentById(pid))
      );
      for (const res of results) {
        if (res.status === 'fulfilled' && res.value && res.value.id) {
          commentMap.set(normalizeCommentId(res.value.id), res.value);
        }
      }
    }
  }

  // 4. Compute exact nesting depth for every comment node (0 = direct reply to t3_ post)
  const depthMemo = new Map<string, number>();
  const resolveDepth = (cid: string, visited: Set<string>): number => {
    if (depthMemo.has(cid)) return depthMemo.get(cid)!;
    if (visited.has(cid)) return 0;
    visited.add(cid);

    const node = commentMap.get(cid);
    if (!node) return 0;

    const parentId = (node.parentId || '').trim();
    if (!parentId || parentId.startsWith('t3_')) {
      depthMemo.set(cid, 0);
      return 0;
    }

    const normParent = normalizeCommentId(parentId);
    if (!commentMap.has(normParent)) {
      depthMemo.set(cid, 1);
      return 1;
    }

    const d = resolveDepth(normParent, visited) + 1;
    depthMemo.set(cid, d);
    return d;
  };

  const formattedComments: ExtractedComment[] = [];
  for (const [cid, c] of commentMap.entries()) {
    const depth = resolveDepth(cid, new Set<string>());
    formattedComments.push({
      'comment ID': stripPrefix(c.id),
      'parent post ID': stripPrefix(c.postId || postId),
      'parent comment ID': stripPrefix(c.parentId || postId),
      subreddit: c.subredditName || targetSubreddit,
      'comment text': c.body ?? '',
      author: c.authorName ?? '[deleted]',
      timestamp: c.createdAt ? Math.floor(new Date(c.createdAt).getTime() / 1000) : 0,
      'score/upvotes': typeof c.score === 'number' ? c.score : 0,
      depth,
      is_top_level: depth === 0,
    });
  }

  const isComplete =
    !hitCap &&
    !isNearTimeout() &&
    (commentMap.size >= expectedCount || expectedCount - commentMap.size <= 2);

  return {
    comments: formattedComments,
    status: isComplete ? 'COMPLETE' : 'PARTIAL_CAPPED',
  };
}

async function executeHarvest(payload: ConfigPayload) {
  const routeStartMs = Date.now();
  const MAX_RUNTIME_MS = 23000;
  const isNearTimeout = () => Date.now() - routeStartMs >= MAX_RUNTIME_MS;

  const TARGET_SUBREDDIT = getTargetSubreddit(payload);
  const HARVEST_MODE = getHarvestMode(payload);
  const BATCH_ID = payload.batchId?.trim() || null;

  console.log(
    `\n==================== START STREAM HARVEST: r/${TARGET_SUBREDDIT} [MODE: ${HARVEST_MODE.toUpperCase()}]${
      BATCH_ID ? ` [BATCH: ${BATCH_ID}]` : ''
    } ====================`
  );
  await flushStdout(20);

  let postCount = 0;
  let commentCount = 0;

  try {
    if (HARVEST_MODE === 'verify_and_harvest') {
      const rawIds = Array.isArray(payload.batchPostIds) ? payload.batchPostIds : [];
      const maxCommentsCap = payload.maxCommentsPerPost || 2000;
      const processedIds: string[] = [];
      let activeCount = 0;
      let deadCount = 0;

      const SUB_CHUNK_SIZE = 8;
      for (let i = 0; i < rawIds.length; i += SUB_CHUNK_SIZE) {
        if (isNearTimeout()) {
          console.log(
            `⏱️ [Watchdog] Reached 23s budget after ${processedIds.length}/${rawIds.length} posts.`
          );
          break;
        }

        const chunk = rawIds.slice(i, i + SUB_CHUNK_SIZE);
        const postLookups = await Promise.allSettled(
          chunk.map((rawId) => reddit.getPostById(normalizePostId(rawId)))
        );

        for (let j = 0; j < chunk.length; j++) {
          const rawItem = chunk[j];
          if (!rawItem) continue;

          const cleanId = stripPrefix(rawItem);
          const fullId = normalizePostId(cleanId);
          const lookup = postLookups[j];

          let livePost: any = null;
          if (lookup && lookup.status === 'fulfilled') {
            livePost = lookup.value;
          }

          const liveStatus = classifyLivePost(livePost);
          processedIds.push(cleanId);
          postCount++;

          if (liveStatus !== 'TRUE' || !livePost) {
            deadCount++;
            const deadRecord: VerifiedPostRecord = {
              post_id: cleanId,
              full_id: fullId,
              subreddit: TARGET_SUBREDDIT,
              exists_on_reddit: liveStatus,
              live_title: livePost?.title ?? '',
              live_body: livePost?.body ?? '',
              live_author: livePost?.authorName ?? '[deleted]',
              live_score: typeof livePost?.score === 'number' ? livePost.score : 0,
              live_num_comments:
                typeof livePost?.numberOfComments === 'number' ? livePost.numberOfComments : 0,
              live_created_utc: livePost?.createdAt
                ? Math.floor(new Date(livePost.createdAt).getTime() / 1000)
                : 0,
              live_permalink: livePost?.permalink ? `https://reddit.com${livePost.permalink}` : '',
              comment_tree_status: 'SKIPPED_DEAD',
              fetched_comment_count: 0,
            };
            console.log(`POST_VERIFY_ROW:${JSON.stringify(deadRecord)}`);
            continue;
          }

          activeCount++;
          const expectedComments =
            typeof livePost.numberOfComments === 'number' ? livePost.numberOfComments : 0;

          let fetchedComments: ExtractedComment[] = [];
          let treeStatus: 'NO_COMMENTS' | 'COMPLETE' | 'PARTIAL_CAPPED' = 'NO_COMMENTS';

          if (expectedComments > 0 && !isNearTimeout()) {
            const treeRes = await harvestCompleteCommentTree(
              fullId,
              livePost.subredditName || TARGET_SUBREDDIT,
              expectedComments,
              maxCommentsCap,
              isNearTimeout
            );
            fetchedComments = treeRes.comments;
            treeStatus = treeRes.status;
          } else if (expectedComments > 0) {
            treeStatus = 'PARTIAL_CAPPED';
          }

          const activeRecord: VerifiedPostRecord = {
            post_id: cleanId,
            full_id: fullId,
            subreddit: livePost.subredditName || TARGET_SUBREDDIT,
            exists_on_reddit: 'TRUE',
            live_title: livePost.title ?? '',
            live_body: livePost.body ?? '',
            live_author: livePost.authorName ?? '[deleted]',
            live_score: typeof livePost.score === 'number' ? livePost.score : 0,
            live_num_comments: expectedComments,
            live_created_utc: livePost.createdAt
              ? Math.floor(new Date(livePost.createdAt).getTime() / 1000)
              : 0,
            live_permalink: livePost.permalink ? `https://reddit.com${livePost.permalink}` : '',
            comment_tree_status: treeStatus,
            fetched_comment_count: fetchedComments.length,
          };

          console.log(`POST_VERIFY_ROW:${JSON.stringify(activeRecord)}`);

          for (const commRow of fetchedComments) {
            console.log(`COMMENT_ROW:${JSON.stringify(commRow)}`);
            commentCount++;
            if (commentCount % 25 === 0) await flushStdout(10);
          }
          await flushStdout(15);
        }
      }

      const processedSet = new Set(processedIds);
      const remainingIds = rawIds.map(stripPrefix).filter((id) => !processedSet.has(id));

      console.log(
        `BATCH_SUMMARY:${JSON.stringify({
          batchId: BATCH_ID,
          processedIds,
          remainingIds,
          activeCount,
          deadCount,
          commentsExtracted: commentCount,
        })}`
      );
      await flushStdout(20);
    } else if (HARVEST_MODE === 'date_range') {
      const { startMs, endMs } = parseDateBounds(
        payload.startDate?.trim() || null,
        payload.endDate?.trim() || null
      );
      const includeComments = Boolean(payload.includeComments);

      let afterToken: string | undefined = undefined;
      let reachedOlderPosts = false;
      let totalScanned = 0;
      const MAX_SCAN_LIMIT = 1000;

      console.log('\n###--- START_POSTS_EXPORT ---###');
      await flushStdout(20);

      while (!reachedOlderPosts && totalScanned < MAX_SCAN_LIMIT && !isNearTimeout()) {
        const fetchLimit = Math.min(100, MAX_SCAN_LIMIT - totalScanned);
        const batch = await reddit
          .getNewPosts({
            subredditName: TARGET_SUBREDDIT,
            limit: fetchLimit,
            after: afterToken as `t3_${string}` | undefined,
          })
          .all();

        if (!batch || batch.length === 0) break;
        totalScanned += batch.length;

        for (const post of batch) {
          const postTimeMs = post.createdAt ? new Date(post.createdAt).getTime() : 0;
          if (postTimeMs > endMs) {
            continue;
          } else if (postTimeMs >= startMs && postTimeMs <= endMs) {
            const postRow: ExtractedPost = {
              'post ID': post.id,
              'subreddit name': post.subredditName || TARGET_SUBREDDIT,
              title: post.title,
              'body/self-text': post.body || '',
              author: post.authorName ?? '[deleted]',
              'creation timestamp': postTimeMs ? Math.floor(postTimeMs / 1000) : 0,
              'score/upvotes': post.score,
              'number of comments': post.numberOfComments,
              'URL/permalink': `https://reddit.com${post.permalink}`,
            };
            console.log(`POST_ROW:${JSON.stringify(postRow)}`);
            postCount++;

            if (includeComments && post.numberOfComments > 0 && !isNearTimeout()) {
              const comments = await reddit.getComments({ postId: post.id, limit: 100 }).all();
              for (const comment of comments) {
                const commentRow: ExtractedComment = {
                  'comment ID': comment.id,
                  'parent post ID': comment.postId,
                  'parent comment ID': comment.parentId,
                  subreddit: comment.subredditName || TARGET_SUBREDDIT,
                  'comment text': comment.body,
                  author: comment.authorName ?? '[deleted]',
                  timestamp: comment.createdAt
                    ? Math.floor(new Date(comment.createdAt).getTime() / 1000)
                    : 0,
                  'score/upvotes': comment.score,
                  role: 'child_comment',
                };
                console.log(`COMMENT_ROW:${JSON.stringify(commentRow)}`);
                commentCount++;
              }
            }
          } else {
            reachedOlderPosts = true;
            break;
          }
        }

        const lastItem = batch[batch.length - 1];
        if (!lastItem || !lastItem.id) break;
        afterToken = normalizePostId(lastItem.id);
        await flushStdout(20);
      }
      console.log('###--- END_POSTS_EXPORT ---###\n');
    } else if (HARVEST_MODE === 'comment') {
      const rawCid = payload.targetCommentId?.trim();
      if (rawCid && rawCid.toLowerCase() !== 'n') {
        const targetComment = await reddit.getCommentById(normalizeCommentId(rawCid));
        if (targetComment) {
          console.log('\n###--- START_COMMENTS_EXPORT ---###');
          const targetRow: ExtractedComment = {
            'comment ID': targetComment.id,
            'parent post ID': targetComment.postId,
            'parent comment ID': targetComment.parentId,
            subreddit: targetComment.subredditName || TARGET_SUBREDDIT,
            'comment text': targetComment.body,
            author: targetComment.authorName ?? '[deleted]',
            timestamp: targetComment.createdAt
              ? Math.floor(new Date(targetComment.createdAt).getTime() / 1000)
              : 0,
            'score/upvotes': targetComment.score,
            role: 'target_comment',
          };
          console.log(`COMMENT_ROW:${JSON.stringify(targetRow)}`);
          commentCount++;
          console.log('###--- END_COMMENTS_EXPORT ---###\n');
        }
      }
    } else if (HARVEST_MODE === 'post') {
      const rawPid = payload.targetPostId?.trim();
      let targetPost: any = null;
      if (rawPid && rawPid.toLowerCase() !== 'n') {
        targetPost = await reddit.getPostById(normalizePostId(rawPid));
      } else {
        const fetchedPosts = await reddit
          .getHotPosts({ subredditName: TARGET_SUBREDDIT, limit: 25 })
          .all();
        if (fetchedPosts.length > 0) {
          targetPost = fetchedPosts[Math.floor(Math.random() * fetchedPosts.length)];
        }
      }
      if (targetPost) {
        console.log('\n###--- START_POSTS_EXPORT ---###');
        const postRow: ExtractedPost = {
          'post ID': targetPost.id,
          'subreddit name': targetPost.subredditName || TARGET_SUBREDDIT,
          title: targetPost.title,
          'body/self-text': targetPost.body || '',
          author: targetPost.authorName ?? '[deleted]',
          'creation timestamp': targetPost.createdAt
            ? Math.floor(new Date(targetPost.createdAt).getTime() / 1000)
            : 0,
          'score/upvotes': targetPost.score,
          'number of comments': targetPost.numberOfComments,
          'URL/permalink': `https://reddit.com${targetPost.permalink}`,
        };
        console.log(`POST_ROW:${JSON.stringify(postRow)}`);
        postCount++;
        console.log('###--- END_POSTS_EXPORT ---###\n');
      }
    } else {
      const shouldExportPosts = HARVEST_MODE === 'posts' || HARVEST_MODE === 'both';
      const shouldExportComments = HARVEST_MODE === 'comments' || HARVEST_MODE === 'both';
      const posts = await reddit.getHotPosts({ subredditName: TARGET_SUBREDDIT, limit: 100 }).all();

      for (const post of posts) {
        if (shouldExportPosts) {
          const postRow: ExtractedPost = {
            'post ID': post.id,
            'subreddit name': post.subredditName || TARGET_SUBREDDIT,
            title: post.title,
            'body/self-text': post.body || '',
            author: post.authorName ?? '[deleted]',
            'creation timestamp': post.createdAt
              ? Math.floor(new Date(post.createdAt).getTime() / 1000)
              : 0,
            'score/upvotes': post.score,
            'number of comments': post.numberOfComments,
            'URL/permalink': `https://reddit.com${post.permalink}`,
          };
          console.log(`POST_ROW:${JSON.stringify(postRow)}`);
          postCount++;
        }

        if (shouldExportComments && commentCount < 550 && post.numberOfComments > 0) {
          const comments = await reddit.getComments({ postId: post.id, limit: 50 }).all();
          for (const comment of comments) {
            if (commentCount >= 550) break;
            const commentRow: ExtractedComment = {
              'comment ID': comment.id,
              'parent post ID': comment.postId,
              'parent comment ID': comment.parentId,
              subreddit: comment.subredditName || TARGET_SUBREDDIT,
              'comment text': comment.body,
              author: comment.authorName ?? '[deleted]',
              timestamp: comment.createdAt
                ? Math.floor(new Date(comment.createdAt).getTime() / 1000)
                : 0,
              'score/upvotes': comment.score,
            };
            console.log(`COMMENT_ROW:${JSON.stringify(commentRow)}`);
            commentCount++;
          }
        }
      }
    }
  } catch (error) {
    console.error(`❌ Extraction runtime error: ${error}`);
  }

  console.log(
    `==================== END STREAM HARVEST: r/${TARGET_SUBREDDIT}${
      BATCH_ID ? ` [BATCH: ${BATCH_ID}]` : ''
    } ====================\n`
  );
  await flushStdout(25);

  return {
    postCount,
    commentCount,
    batchId: BATCH_ID,
  };
}

let lastExecutedBatchId: string | null = null;

app.post('/internal/triggers/app-upgrade', async (c) => {
  if (config.harvestMode === 'verify_and_harvest') {
    const incomingBatchId = config.batchId?.trim() || null;
    if (incomingBatchId && incomingBatchId === lastExecutedBatchId) {
      return c.json({ status: 'skipped_duplicate_batch', batchId: incomingBatchId });
    }
    lastExecutedBatchId = incomingBatchId;
    const res = await executeHarvest(config);
    return c.json({ status: 'ok', ...res });
  }
  return c.json({ status: 'ignored_non_batch_mode' });
});

app.post('/internal/cron/tick', async (c) => {
  return c.json({ status: 'ok' });
});

app.post('/internal/menu/post-create', async (c) => {
  const res = await executeHarvest(config);
  return c.json({
    showToast: {
      text: `Harvest Complete: ${res.postCount} Post(s) & ${res.commentCount} Comment(s) processed!`,
    },
  });
});

app.post('/api/harvest-batch', async (c) => {
  let bodyPayload: ConfigPayload = {};
  try {
    bodyPayload = (await c.req.json()) as ConfigPayload;
  } catch {
    bodyPayload = {};
  }
  const mergedPayload: ConfigPayload = { ...config, ...bodyPayload };
  const res = await executeHarvest(mergedPayload);
  return c.json({ status: 'ok', ...res });
});

serve({ fetch: app.fetch, createServer, port: getServerPort() });
export default app;