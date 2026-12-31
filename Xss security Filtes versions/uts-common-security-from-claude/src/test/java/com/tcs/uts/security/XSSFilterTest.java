package com.tcs.uts.security;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.*;

class XSSFilterTest {
    private final XssProperties props = new XssProperties();
    private final XSSFilter filter = new XSSFilter(props);

    private record Result(int status, MockFilterChain chain) {}

    private Result run(MockHttpServletRequest req) throws Exception {
        var res = new MockHttpServletResponse();
        var chain = new MockFilterChain();
        filter.doFilter(req, res, chain);
        return new Result(res.getStatus(), chain);
    }

    private MockHttpServletRequest json(String body) {
        var req = new MockHttpServletRequest("POST", "/reports");
        req.setContentType("application/json");
        req.setContent(body.getBytes(StandardCharsets.UTF_8));
        return req;
    }

    private MockHttpServletRequest upload(String fileName, byte[] data) {
        var req = new MockHttpServletRequest("POST", "/upload");
        req.setContentType("multipart/form-data; boundary=x");
        req.addPart(new MockPart("file", fileName, data));
        return req;
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "<script>alert(1)</script>", "<img src=x onerror=alert(1)>", "<svg/onload=alert(1)>",
            "\\\" onmouseover=\\\"alert(1)", "javascript:alert(1)", "  JaVa\\tScRiPt:alert(1)",
            "\\u003cscript>", "&#60;script>", "%3Cscript%3E",
            "' OR '1'='1", "1 UNION SELECT password", "1; DROP TABLE users"})
    void attacksRejected(String payload) throws Exception {
        assertEquals(400, run(json("{\"a\":[{\"b\":\"" + payload + "\"}]}")).status());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "O'Brien", "retrieval(2022)", "Set alert for tax (VAT)", "Click the 'update' button",
            "a < b and b > c", "Tom & Jerry", "ગુજરાતી લખાણ", "20,000.00", "x = x; note",
            "Learn JavaScript: the basics", "discount 5%s"})
    void normalTextPasses(String text) throws Exception {
        var r = run(json("{\"a\":\"" + text + "\"}"));
        assertEquals(200, r.status(), text);
        assertEquals("{\"a\":\"" + text + "\"}",
                new String(r.chain().getRequest().getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    }

    @Test
    void bodyCanBeReadTwice() throws Exception {
        var forwarded = run(json("{\"a\":\"ok\"}")).chain().getRequest();
        assertArrayEquals(forwarded.getInputStream().readAllBytes(), forwarded.getInputStream().readAllBytes());
    }

    @Test
    void clientCannotChooseSkipFields() throws Exception {
        assertEquals(400, run(json("{\"fieldsToSkip\":\"a\",\"a\":\"<script>\"}")).status());
    }

    @Test
    void serverSkipWorksOnlyForThatEndpoint() throws Exception {
        props.setSkipFields(Map.of("POST /reports", Set.of("html")));
        assertEquals(200, run(json("{\"html\":\"<b>x</b>\"}")).status());
        var other = json("{\"html\":\"<b>x</b>\"}");
        other.setRequestURI("/other");
        assertEquals(400, run(other).status());
    }

    @Test
    void brokenOrDoubleJsonRejected() throws Exception {
        assertEquals(400, run(json("{\"a\":")).status());
        assertEquals(400, run(json("{} {}")).status());
    }

    @Test
    void queryParamRejected() throws Exception {
        var req = new MockHttpServletRequest("GET", "/search");
        req.addParameter("q", "<script>");
        assertEquals(400, run(req).status());
    }

    @Test
    void fakeContentDispositionNoLongerBypasses() throws Exception {
        var req = json("Content-Disposition: form-data <script>");
        req.setContentType("text/plain");
        assertEquals(400, run(req).status());
    }

    @Test
    void largeBodyRejected() throws Exception {
        props.setMaxBodyBytes(10);
        assertEquals(413, run(json("{\"a\":\"123456789\"}")).status());
    }

    @Test
    void realPdfPasses() throws Exception {
        assertEquals(200, run(upload("a.pdf", "%PDF-1.7 ...".getBytes())).status());
    }

    @Test
    void badFilesRejected() throws Exception {
        assertEquals(400, run(upload("a.pdf", "<html></html>".getBytes())).status());
        assertEquals(400, run(upload("a.html", "<html></html>".getBytes())).status());
        assertEquals(400, run(upload("a.exe", "MZ".getBytes())).status());
        assertEquals(400, run(upload("../a.pdf", "%PDF-1".getBytes())).status());
        assertEquals(400, run(upload("a.csv", "name\n=1+1".getBytes())).status());
        assertEquals(400, run(upload("a.csv", "name\n<script>".getBytes())).status());
    }

    @Test
    void csvWithNegativeNumberPasses() throws Exception {
        assertEquals(200, run(upload("a.csv", "name,amt\nRaj,-500.00\n".getBytes())).status());
    }

    @Test
    void xlsxStructureChecked() throws Exception {
        assertEquals(200, run(upload("a.xlsx", zip("[Content_Types].xml", "xl/workbook.xml"))).status());
        assertEquals(400, run(upload("a.xlsx", zip("x.txt"))).status());
        assertEquals(400, run(upload("a.xlsx",
                zip("[Content_Types].xml", "xl/workbook.xml", "xl/vbaProject.bin"))).status());
    }

    @Test
    void multipartTextAndJsonPartsChecked() throws Exception {
        var text = upload("a.pdf", "%PDF-1".getBytes());
        text.addPart(new MockPart("comment", "<script>".getBytes()));
        assertEquals(400, run(text).status());

        var jsonPart = upload("a.pdf", "%PDF-1".getBytes());
        var part = new MockPart("meta", "blob", "{\"n\":\"<b>\"}".getBytes());
        part.getHeaders().set("Content-Type", "application/json");
        jsonPart.addPart(part);
        assertEquals(400, run(jsonPart).status());
    }

    private static byte[] zip(String... names) throws Exception {
        var out = new ByteArrayOutputStream();
        try (var z = new ZipOutputStream(out)) {
            for (String n : names) { z.putNextEntry(new ZipEntry(n)); z.closeEntry(); }
        }
        return out.toByteArray();
    }
}
