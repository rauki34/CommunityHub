package com.hmdp.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 上传图片删除路径穿越防护测试（纯单元测试，不启动 Spring）。
 */
class UploadPathTest {

    private final UploadController controller = new UploadController();

    @Test
    @DisplayName("合法路径：createNewFileName 生成形状可被解析到上传根目录内")
    void resolveBlogImage_validGeneratedPath_resolvesInsideRoot(@TempDir Path tempDir) throws Exception {
        String relative = controller.createNewFileName("photo.jpg");
        assertTrue(relative.matches("/blogs/(?:[0-9]|1[0-5])/(?:[0-9]|1[0-5])/[0-9a-fA-F-]{36}\\.jpg"),
                "上传路径形状应与删除校验规则一致: " + relative);

        File root = tempDir.toFile();
        File resolved = UploadController.resolveBlogImage(root, relative);
        Path rootPath = root.getCanonicalFile().toPath();
        assertTrue(resolved.toPath().startsWith(rootPath), "解析结果必须位于上传根目录内");
        assertEquals(relative.substring(1).replace('/', File.separatorChar), rootPath.relativize(resolved.toPath()).toString());
    }

    @Test
    @DisplayName("合法路径：不带前导斜杠的同一形状同样允许")
    void resolveBlogImage_pathWithoutLeadingSlash_allowed(@TempDir Path tempDir) throws Exception {
        String uuid = UUID.randomUUID().toString();
        File resolved = UploadController.resolveBlogImage(tempDir.toFile(), "blogs/12/15/" + uuid + ".png");
        assertTrue(resolved.getCanonicalPath().startsWith(tempDir.toFile().getCanonicalPath()));
        assertEquals(uuid + ".png", resolved.getName());
    }

    @Test
    @DisplayName("拒绝目录穿越：../ 与多级回退路径被拒绝")
    void resolveBlogImage_traversal_rejected(@TempDir Path tempDir) throws Exception {
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "../../x.jpg"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/2/../../../../etc/passwd"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "blogs/1/2/" + UUID.randomUUID() + ".jpg/../../../x"));
    }

    @Test
    @DisplayName("拒绝绝对路径与非法后缀")
    void resolveBlogImage_absoluteOrBadSuffix_rejected(@TempDir Path tempDir) throws Exception {
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "C:\\Windows\\win.ini"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/etc/passwd"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/2/" + UUID.randomUUID() + ".j/../p"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/2/" + UUID.randomUUID() + ".toolongextension"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/2/not-a-uuid.jpg"));
    }

    @Test
    @DisplayName("拒绝不在 blogs/xx/xx 形状内的路径与目录名")
    void resolveBlogImage_outsideBlogsShapeOrDirectory_rejected(@TempDir Path tempDir) throws Exception {
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/16/1/" + UUID.randomUUID() + ".jpg"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/" + UUID.randomUUID() + ".jpg"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/blogs/1/2/"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), "/other/1/2/" + UUID.randomUUID() + ".jpg"));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(tempDir.toFile(), null));
    }

    @Test
    @DisplayName("符号链接逃逸：目标指向根目录外时被 canonical 校验拒绝")
    void resolveBlogImage_symlinkEscape_rejected(@TempDir Path tempDir) throws Exception {
        Path root = Files.createDirectories(tempDir.resolve("root"));
        Path outside = Files.createDirectories(tempDir.resolve("outside"));
        Path outsideFile = Files.write(outside.resolve("victim.jpg"), "x".getBytes(StandardCharsets.UTF_8));
        Path link = root.resolve("blogs/1/2");
        Files.createDirectories(link.getParent() == null ? root : link.getParent());
        String uuidName = UUID.randomUUID().toString() + ".jpg";
        try {
            Files.createSymbolicLink(link, outside);
        } catch (UnsupportedOperationException | java.io.IOException e) {
            // Windows 无权限创建符号链接时跳过该断言（其余校验仍有效）
            return;
        }
        assertTrue(Files.exists(outsideFile));
        assertThrows(IllegalArgumentException.class,
                () -> UploadController.resolveBlogImage(root.toFile(), "/blogs/1/2/" + uuidName));
    }
}
