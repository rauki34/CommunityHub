package com.hmdp.aspect;

import com.hmdp.annotation.RateLimiter;
import com.hmdp.dto.Result;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.reflect.MethodSignature;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.lang.reflect.Method;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RateLimitAspectTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ProceedingJoinPoint joinPoint;
    @Mock
    private MethodSignature methodSignature;

    private RateLimitAspect aspect;

    public static class DummyEndpoint {
        @RateLimiter(key = "shop:query", windowSeconds = 1, count = 20, dimension = "ip")
        public Result query() {
            return Result.ok();
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        aspect = new RateLimitAspect();
        ReflectionTestUtils.setField(aspect, "stringRedisTemplate", stringRedisTemplate);
        Method method = DummyEndpoint.class.getMethod("query");
        lenient().when(methodSignature.getMethod()).thenReturn(method);
        lenient().when(joinPoint.getSignature()).thenReturn(methodSignature);
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setRemoteAddr("10.0.0.1");
        request.addHeader("X-Forwarded-For", "1.2.3.4, 5.6.7.8");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(request));
    }

    @AfterEach
    void tearDown() {
        RequestContextHolder.resetRequestAttributes();
    }

    private void stubAllowed(long result) {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(result);
    }

    @Test
    @DisplayName("默认不信任 X-Forwarded-For：按 remoteAddr 生成限流 key，且只向 Lua 传 window/count 两个参数")
    void around_default_usesRemoteAddrAndTwoScriptArgs() throws Throwable {
        stubAllowed(1L);
        when(joinPoint.proceed()).thenReturn(Result.ok());

        Object ret = aspect.around(joinPoint);

        assertTrue(((Result) ret).getSuccess());
        verify(joinPoint).proceed();
        // 不传应用侧时间戳（由 Lua 内部 TIME 生成），只传 window/count
        verify(stringRedisTemplate).execute(any(RedisScript.class),
                eq(Collections.singletonList("shop:query:ip:10.0.0.1")), eq("1"), eq("20"));
    }

    @Test
    @DisplayName("开启 trust-forwarded-for 后才使用 X-Forwarded-For 第一个地址")
    void around_trustForwardedForTrue_usesForwardedIp() throws Throwable {
        ReflectionTestUtils.setField(aspect, "trustForwardedFor", true);
        stubAllowed(1L);
        when(joinPoint.proceed()).thenReturn(Result.ok());

        aspect.around(joinPoint);

        verify(stringRedisTemplate).execute(any(RedisScript.class),
                eq(Collections.singletonList("shop:query:ip:1.2.3.4")), eq("1"), eq("20"));
    }

    @Test
    @DisplayName("超过窗口限制：返回限流提示且不执行业务方法")
    void around_limitExceeded_returnsFailWithoutProceeding() throws Throwable {
        stubAllowed(0L);

        Object ret = aspect.around(joinPoint);

        assertFalse(((Result) ret).getSuccess());
        assertEquals("操作过于频繁，请稍后再试", ((Result) ret).getErrorMsg());
        verify(joinPoint, never()).proceed();
    }
}
