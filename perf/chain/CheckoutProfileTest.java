public final class CheckoutProfileTest {
    private static final String EXECUTE = "com.mall.common.util.LuaScriptExecutor.executeRaw";
    private static final String FILL = "java.lang.Throwable.fillInStackTrace";
    private static final String SOURCE = "org.springframework.scripting.support.ResourceScriptSource.";
    private static final String MODIFIED = SOURCE + "isModified";
    private static final String TIMESTAMP = SOURCE + "retrieveLastModifiedTime";
    private static final String SCRIPT = SOURCE + "getScriptAsString";
    private static final String STREAM = "org.springframework.core.io.ClassPathResource.getInputStream";
    private static final String FILE_TIME = "org.springframework.core.io.AbstractFileResolvingResource.lastModified";

    private static void expect(String expected, String... frames) {
        var stack = new CheckoutProfile.LuaStack();
        for (String frame : frames) {
            int split = frame.lastIndexOf('.');
            if (stack.visit(frame.substring(0, split), frame.substring(split + 1))) break;
        }
        if (!expected.equals(stack.label())) {
            throw new AssertionError("Expected " + expected + ", got " + stack.label());
        }
    }

    public static void main(String[] args) {
        expect("remaining", FILL, FILE_TIME, TIMESTAMP, MODIFIED);
        expect("remaining", FILL, MODIFIED, "com.mall.common.util.LuaScriptExecutor.execute");
        expect("remaining", FILL, MODIFIED, "com.mall.other.LuaScriptExecutor.executeRaw");
        expect("execute", EXECUTE, MODIFIED, FILL);
        expect("execute", SOURCE + "toString", "org.springframework.core.io.ClassPathResource.equals", EXECUTE);
        expect("execute", "java.lang.Exception.fillInStackTrace", "com.mall.other.ResourceScriptSource.isModified", EXECUTE);
        expect("execute_fill", FILL, EXECUTE);
        expect("modified", MODIFIED, EXECUTE);
        expect("modified", TIMESTAMP, SCRIPT, EXECUTE);
        expect("modified", MODIFIED, FILL, EXECUTE);
        expect("modified_fill", FILL, FILL, FILE_TIME, TIMESTAMP, MODIFIED, EXECUTE);
        expect("modified_fill", FILL, TIMESTAMP, "com.mall.common.util.LuaScriptExecutor.getOrLoadScript", EXECUTE);
        expect("resource", STREAM, EXECUTE);
        expect("resource", SCRIPT, EXECUTE);
        expect("resource_fill", FILL, FILE_TIME, EXECUTE);
        expect("resource_fill", FILL, STREAM, "org.springframework.core.io.support.EncodedResource.getReader",
                SCRIPT, EXECUTE);
    }
}
