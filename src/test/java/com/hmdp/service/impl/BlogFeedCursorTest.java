package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.AbstractWrapper;
import com.hmdp.dto.Result;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class BlogFeedCursorTest {

    @Mock
    private BlogMapper blogMapper;
    @Mock
    private IUserService userService;
    @Mock
    private IFollowService followService;
    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ZSetOperations<String, String> zSetOperations;
    private BlogServiceImpl blogService;

    @BeforeEach
    void setUp() {
        blogService = new BlogServiceImpl();
        ReflectionTestUtils.setField(blogService, "baseMapper", blogMapper);
        ReflectionTestUtils.setField(blogService, "userService", userService);
        ReflectionTestUtils.setField(blogService, "followService", followService);
        ReflectionTestUtils.setField(blogService, "stringRedisTemplate", stringRedisTemplate);
        UserDTO user = new UserDTO();
        user.setId(7L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    @DisplayName("滚动分页：同一毫秒多篇（相同 score）翻页不重复、不遗漏")
    void queryBlogOfFollow_sameScoreMultiplePages_noDuplicateNoMiss() {
        final long score = 1000L;
        // Redis ZREVRANGE 同分按 value 字典序倒序返回
        List<String> order = Arrays.asList("5", "4", "3", "2", "1");
        final List<ZSetOperations.TypedTuple<String>> all = new ArrayList<>();
        Map<Long, Blog> blogMap = new HashMap<>();
        for (String idStr : order) {
            long id = Long.valueOf(idStr);
            all.add(new DefaultTypedTuple<>(idStr, (double) score));
            Blog blog = new Blog();
            blog.setId(id);
            blog.setUserId(100L + id);
            blogMap.put(id, blog);
        }

        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        when(zSetOperations.reverseRangeByScoreWithScores(eq(RedisConstants.FEED_KEY + 7L),
                anyDouble(), anyDouble(), anyLong(), anyLong()))
                .thenAnswer(invocation -> {
                    double max = invocation.getArgument(2);
                    long offset = invocation.getArgument(3);
                    long count = invocation.getArgument(4);
                    List<ZSetOperations.TypedTuple<String>> eligible = new ArrayList<>();
                    for (ZSetOperations.TypedTuple<String> tuple : all) {
                        if (tuple.getScore() <= max) {
                            eligible.add(tuple);
                        }
                    }
                    eligible.sort((a, b) -> {
                        int cmp = Double.compare(b.getScore(), a.getScore());
                        return cmp != 0 ? cmp : b.getValue().compareTo(a.getValue());
                    });
                    int start = (int) Math.min(offset, eligible.size());
                    int end = (int) Math.min(start + count, eligible.size());
                    return new LinkedHashSet<>(eligible.subList(start, end));
                });

        // 模拟 selectList：按 wrapper 中的 id 参数返回对应博客
        when(blogMapper.selectList(any())).thenAnswer(invocation -> {
            AbstractWrapper<?, ?, ?> wrapper = invocation.getArgument(0);
            // 先触发 SQL 片段生成，再读取参数映射（MyBatis-Plus 惰性构建参数）
            wrapper.getSqlSegment();
            List<Blog> result = new ArrayList<>();
            Set<Long> seen = new HashSet<>();
            for (Object value : wrapper.getParamNameValuePairs().values()) {
                if (value instanceof Number) {
                    long id = ((Number) value).longValue();
                    if (seen.add(id) && blogMap.containsKey(id)) {
                        result.add(blogMap.get(id));
                    }
                }
            }
            return result;
        });
        when(userService.listByIds(anyCollection())).thenReturn(Collections.emptyList());
        when(stringRedisTemplate.executePipelined(any(RedisCallback.class))).thenReturn(Collections.emptyList());

        List<Long> collected = new ArrayList<>();
        Long max = score;
        Integer offset = 0;

        // 第 1 页（起始 max 等于数据时间戳，模拟同一毫秒开始翻页）
        Result r1 = blogService.quertBlogOfFollow(max, offset);
        assertTrue(r1.getSuccess());
        ScrollResult p1 = (ScrollResult) r1.getData();
        assertNotNull(p1);
        assertEquals(2, p1.getList().size());
        assertEquals(Long.valueOf(score), p1.getMinTime());
        assertEquals(Integer.valueOf(2), p1.getOffset());
        collectIds(p1, collected);

        // 第 2 页：仍为同一毫秒，offset 应累加 2
        Result r2 = blogService.quertBlogOfFollow(p1.getMinTime(), p1.getOffset());
        ScrollResult p2 = (ScrollResult) r2.getData();
        assertNotNull(p2);
        assertEquals(2, p2.getList().size());
        assertEquals(Long.valueOf(score), p2.getMinTime());
        assertEquals(Integer.valueOf(4), p2.getOffset());
        collectIds(p2, collected);

        // 第 3 页：只剩 1 篇，offset 应累加为 5
        Result r3 = blogService.quertBlogOfFollow(p2.getMinTime(), p2.getOffset());
        ScrollResult p3 = (ScrollResult) r3.getData();
        assertNotNull(p3);
        assertEquals(1, p3.getList().size());
        assertEquals(Long.valueOf(score), p3.getMinTime());
        assertEquals(Integer.valueOf(5), p3.getOffset());
        collectIds(p3, collected);

        // 第 4 页：已读完
        Result r4 = blogService.quertBlogOfFollow(p3.getMinTime(), p3.getOffset());
        assertTrue(r4.getSuccess());
        assertNull(r4.getData());

        assertEquals(5, collected.size(), "翻页应恰好拿到全部 5 篇");
        assertEquals(new HashSet<>(Arrays.asList(1L, 2L, 3L, 4L, 5L)), new HashSet<>(collected),
                "翻页过程不能重复也不能遗漏");
    }

    @SuppressWarnings("unchecked")
    private void collectIds(ScrollResult page, List<Long> collected) {
        List<Blog> blogs = (List<Blog>) page.getList();
        for (Blog blog : blogs) {
            collected.add(blog.getId());
        }
    }

    @Test
    @DisplayName("滚动分页：max 或 offset 为负数直接拒绝，不查询 Redis/DB")
    void queryBlogOfFollow_negativeParams_rejected() {
        assertFalse(blogService.quertBlogOfFollow(-1L, 0).getSuccess());
        assertFalse(blogService.quertBlogOfFollow(1000L, -1).getSuccess());
        assertFalse(blogService.quertBlogOfFollow(null, 0).getSuccess());
        assertFalse(blogService.quertBlogOfFollow(1000L, null).getSuccess());
        verifyNoInteractions(stringRedisTemplate, blogMapper);
    }

    @Test
    @DisplayName("热门博客：页码小于 1 返回失败")
    void queryHotBlog_invalidCurrent_rejected() {
        assertFalse(blogService.queryHotBlog(0).getSuccess());
        assertFalse(blogService.queryHotBlog(-1).getSuccess());
        assertFalse(blogService.queryHotBlog(null).getSuccess());
        verifyNoInteractions(blogMapper);
    }
}
