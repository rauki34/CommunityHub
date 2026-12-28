package com.hmdp.aspect;

import com.hmdp.annotation.RateLimiter;
import com.hmdp.dto.Result;
import com.hmdp.utils.UserHolder;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import javax.annotation.Resource;
import javax.servlet.http.HttpServletRequest;
import java.lang.reflect.Method;

/**
 * Redis + AOP 滑动窗口限流切面。
 */
@Aspect
@Component
public class RateLimitAspect {

    private static final DefaultRedisScript<Long> SLIDING_WINDOW_SCRIPT;

    static {
        SLIDING_WINDOW_SCRIPT = new DefaultRedisScript<>();
        SLIDING_WINDOW_SCRIPT.setLocation(new ClassPathResource("sliding_window.lua"));
        SLIDING_WINDOW_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 是否信任客户端请求头 X-Forwarded-For。
     * 默认 false：使用 TCP 连接的对端地址，防止客户端伪造 X-Forwarded-For 绕过按 IP 限流；
     * 仅当应用部署在可信网关（如 Nginx）之后且网关会覆盖该请求头时才可开启。
     */
    @Value("${hmdp.rate-limit.trust-forwarded-for:false}")
    private boolean trustForwardedFor = false;

    @Around("@annotation(com.hmdp.annotation.RateLimiter)")
    public Object around(ProceedingJoinPoint joinPoint) throws Throwable {
        MethodSignature signature = (MethodSignature) joinPoint.getSignature();
        Method method = signature.getMethod();
        RateLimiter rateLimiter = method.getAnnotation(RateLimiter.class);

        String key = buildKey(rateLimiter);
        // 时间戳由 sliding_window.lua 内 redis.call('time') 生成，应用侧不再传 now
        Long allowed = stringRedisTemplate.execute(
                SLIDING_WINDOW_SCRIPT,
                java.util.Collections.singletonList(key),
                String.valueOf(rateLimiter.windowSeconds()),
                String.valueOf(rateLimiter.count())
        );

        if (allowed == null || allowed == 0L) {
            return Result.fail("操作过于频繁，请稍后再试");
        }
        return joinPoint.proceed();
    }

    private String buildKey(RateLimiter rateLimiter) {
        String base = rateLimiter.key();
        String dimension = rateLimiter.dimension();
        if ("ip".equalsIgnoreCase(dimension)) {
            return base + ":ip:" + clientIp();
        }
        if ("user".equalsIgnoreCase(dimension)) {
            Long userId = UserHolder.getUser() == null ? 0L : UserHolder.getUser().getId();
            return base + ":user:" + userId;
        }
        return base;
    }

    private String clientIp() {
        ServletRequestAttributes attributes = (ServletRequestAttributes) RequestContextHolder.getRequestAttributes();
        if (attributes == null) {
            return "unknown";
        }
        HttpServletRequest request = attributes.getRequest();
        if (!trustForwardedFor) {
            // 默认不信 X-Forwarded-For，避免客户端伪造请求头绕过 IP 限流
            String remoteAddr = request.getRemoteAddr();
            return remoteAddr == null ? "unknown" : remoteAddr;
        }
        String ip = request.getHeader("X-Forwarded-For");
        if (ip == null || ip.isEmpty() || "unknown".equalsIgnoreCase(ip)) {
            String remoteAddr = request.getRemoteAddr();
            return remoteAddr == null ? "unknown" : remoteAddr;
        }
        return ip.split(",")[0].trim();
    }
}
