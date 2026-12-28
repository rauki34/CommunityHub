package com.hmdp.controller;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.StrUtil;
import com.hmdp.dto.Result;
import com.hmdp.utils.SystemConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.File;
import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

@Slf4j
@RestController
@RequestMapping("upload")
public class UploadController {

    /**
     * 合法博客图片相对路径：/blogs/{0-15}/{0-15}/{uuid}.{1-10位字母数字后缀}
     * 与 createNewFileName 生成的路径形状一致，拒绝任何目录穿越或任意文件名。
     */
    private static final Pattern BLOG_IMAGE_PATH = Pattern.compile(
            "/?blogs/(?:[0-9]|1[0-5])/(?:[0-9]|1[0-5])/[0-9a-fA-F-]{36}\\.[a-zA-Z0-9]{1,10}");

    @PostMapping("blog")
    public Result uploadImage(@RequestParam("file") MultipartFile image) {
        try {
            // 获取原始文件名称
            String originalFilename = image.getOriginalFilename();
            // 生成新文件名
            String fileName = createNewFileName(originalFilename);
            // 保存文件
            image.transferTo(new File(SystemConstants.IMAGE_UPLOAD_DIR, fileName));
            // 返回结果
            log.debug("文件上传成功，{}", fileName);
            return Result.ok(fileName);
        } catch (IOException e) {
            throw new RuntimeException("文件上传失败", e);
        }
    }

    @GetMapping("/blog/delete")
    public Result deleteBlogImg(@RequestParam("name") String filename) {
        try {
            File root = new File(SystemConstants.IMAGE_UPLOAD_DIR);
            File file = resolveBlogImage(root, filename);
            if (file.isDirectory()) {
                return Result.fail("错误的文件名称");
            }
            FileUtil.del(file);
            return Result.ok();
        } catch (IOException | IllegalArgumentException e) {
            // 非 createNewFileName 生成形状、目录穿越或规范化失败一律拒绝
            return Result.fail("错误的文件名称");
        }
    }

    /**
     * 将请求文件名解析为上传根目录下的真实文件，校验路径形状并做 canonical 越界检查。
     */
    static File resolveBlogImage(File root, String filename) throws IOException {
        if (root == null || filename == null || !BLOG_IMAGE_PATH.matcher(filename).matches()) {
            throw new IllegalArgumentException("错误的文件名称");
        }
        String relative = filename.startsWith("/") ? filename.substring(1) : filename;
        File canonicalRoot = root.getCanonicalFile();
        File target = new File(canonicalRoot, relative).getCanonicalFile();
        if (!target.toPath().startsWith(canonicalRoot.toPath())) {
            throw new IllegalArgumentException("错误的文件名称");
        }
        return target;
    }

    String createNewFileName(String originalFilename) {
        // 获取后缀
        String suffix = StrUtil.subAfter(originalFilename, ".", true);
        // 生成目录
        String name = UUID.randomUUID().toString();
        int hash = name.hashCode();
        int d1 = hash & 0xF;
        int d2 = (hash >> 4) & 0xF;
        // 判断目录是否存在
        File dir = new File(SystemConstants.IMAGE_UPLOAD_DIR, StrUtil.format("/blogs/{}/{}", d1, d2));
        if (!dir.exists()) {
            dir.mkdirs();
        }
        // 生成文件名
        return StrUtil.format("/blogs/{}/{}/{}.{}", d1, d2, name, suffix);
    }

}
