package com.meepio.middleware.weaver.sdk.spring.support;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 字节码版本守卫测试：确认 {@code weaver-sdk-spring} 产出的是 Java 8（class major 52）字节码，
 * 防止后续误用 JDK 9+ 语法/API 导致核心与 Spring 集成制品无法在 JDK 8 运行。
 *
 * <p>之所以用单测而不是 maven-enforcer/animal-sniffer：离线构建环境不保证这些插件可用；
 * 编译阶段已经通过 {@code --release 8} 拦截 API 使用，这里额外固定产物字节码版本。</p>
 */
class SpringBytecodeCompatibilityTest {
    /** Java 8 class 文件主版本号。 */
    private static final int JAVA_8_MAJOR = 52;

    @Test
    void allCompiledClassesTargetJava8() throws IOException {
        File classesDir = new File("target/classes");
        assertThat(classesDir).as("compiled classes directory").isDirectory();

        List<String> violations = new ArrayList<String>();
        int classCount = 0;
        for (File classFile : collectClassFiles(classesDir)) {
            int major = readClassMajor(classFile);
            classCount++;
            if (major > JAVA_8_MAJOR) {
                violations.add(classFile.getPath() + " -> major " + major);
            }
        }
        assertThat(classCount).as("compiled class count").isGreaterThan(0);
        assertThat(violations).as("classes compiled above Java 8").isEmpty();
    }

    /** 递归收集目录下所有 .class 文件。 */
    private static List<File> collectClassFiles(File dir) {
        List<File> result = new ArrayList<File>();
        File[] children = dir.listFiles();
        if (children == null) {
            return result;
        }
        for (File child : children) {
            if (child.isDirectory()) {
                result.addAll(collectClassFiles(child));
            } else if (child.getName().endsWith(".class")) {
                result.add(child);
            }
        }
        return result;
    }

    /** 读取 class 文件头第 7-8 字节（major version，大端）。 */
    private static int readClassMajor(File classFile) throws IOException {
        DataInputStream input = new DataInputStream(new FileInputStream(classFile));
        try {
            int magic = input.readInt();
            if (magic != 0xCAFEBABE) {
                throw new IOException("invalid class magic in " + classFile.getPath());
            }
            input.readUnsignedShort(); // minor version
            return input.readUnsignedShort(); // major version
        } finally {
            input.close();
        }
    }
}
