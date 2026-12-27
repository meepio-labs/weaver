package com.meepio.middleware.weaver.sdk.spring.boot.autoconfigure;

import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 字节码版本守卫测试：确认 Boot 2 starter 产出 Java 8（class major 52）字节码，
 * 保证 JDK 8 / Spring Boot 2.7 应用可直接使用。
 */
class Boot2BytecodeCompatibilityTest {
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
            input.readUnsignedShort();
            return input.readUnsignedShort();
        } finally {
            input.close();
        }
    }
}
