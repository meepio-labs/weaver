package com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 字节码版本守卫测试：确认 Boot 3 starter 独立产出 Java 17（class major 61）字节码，
 * 与核心 / Boot 2 制品的 Java 8 字节码严格隔离，禁止回流。
 */
class Boot3BytecodeCompatibilityTest {
    /** Java 17 class 文件主版本号。 */
    private static final int JAVA_17_MAJOR = 61;

    @Test
    void allCompiledClassesTargetJava17() throws IOException {
        File classesDir = new File("target/classes");
        assertThat(classesDir).as("compiled classes directory").isDirectory();

        List<String> violations = new ArrayList<String>();
        int classCount = 0;
        for (File classFile : collectClassFiles(classesDir)) {
            int major = readClassMajor(classFile);
            classCount++;
            if (major != JAVA_17_MAJOR) {
                violations.add(classFile.getPath() + " -> major " + major);
            }
        }
        assertThat(classCount).as("compiled class count").isGreaterThan(0);
        assertThat(violations).as("classes not compiled to Java 17").isEmpty();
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
            input.readUnsignedShort();
            return input.readUnsignedShort();
        } finally {
            input.close();
        }
    }
}
