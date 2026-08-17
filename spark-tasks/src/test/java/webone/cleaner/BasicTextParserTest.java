package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

final class BasicTextParserTest {
    @Test
    void decodesEntitiesAndPreservesParagraphs() {
        BasicTextDocument parsed = parse("""
                <!doctype html>
                <html>
                  <head><title>A &amp; B</title></head>
                  <body>
                    <h1>Heading&nbsp;One</h1>
                    <p>First &lt;paragraph&gt;.</p>
                    <p>Second paragraph.</p>
                  </body>
                </html>
                """);

        assertEquals("A & B", parsed.title());
        assertEquals(
                List.of("Heading One", "First <paragraph>.", "Second paragraph."),
                parsed.paragraphs()
        );
        assertEquals("Heading One\nFirst <paragraph>.\nSecond paragraph.", parsed.text());
        assertEquals(parsed.text().length(), parsed.textLength());
        assertEquals("jsoup", parsed.parserName());
        assertNull(parsed.parseError());
    }

    @Test
    void removesScriptsAndHiddenNodes() {
        BasicTextDocument parsed = parse("""
                <html><body>
                  <p>Visible text</p>
                  <script>window.secret = 'ignore';</script>
                  <style>.hidden { display:none }</style>
                  <div hidden><p>Hidden attribute</p></div>
                  <div aria-hidden="true"><p>ARIA hidden</p></div>
                  <p style="display:none">CSS hidden</p>
                </body></html>
                """);

        assertEquals(List.of("Visible text"), parsed.paragraphs());
        assertEquals("Visible text", parsed.text());
        assertFalse(parsed.text().contains("secret"));
    }

    @Test
    void normalizesUnicodeAndZeroWidthCharacters() {
        BasicTextDocument parsed = parse("<p>ＡＢＣ\u200b&nbsp;１２３</p>");

        assertEquals("ABC 123", parsed.text());
    }

    @Test
    void reportsEmptyBody() {
        BasicTextDocument parsed = BasicTextParser.parse(new byte[0]);

        assertEquals("", parsed.text());
        assertEquals(List.of(), parsed.paragraphs());
        assertEquals("empty_body_content", parsed.parseError());
    }

    @Test
    void extractsMainContentAndMetadata() {
        BasicTextDocument parsed = parse("""
                <html>
                  <head>
                    <title>Article Title</title>
                    <meta property="og:type" content="article">
                  </head>
                  <body>
                    <nav><a href="/a">首页</a><a href="/b">栏目</a><a href="/c">登录</a></nav>
                    <article class="content">
                      <h1>Article Title</h1>
                      <p>This is the first substantial paragraph for the article body.</p>
                      <p>This is the second substantial paragraph with enough text for extraction.</p>
                      <p>This is the third substantial paragraph that keeps navigation out.</p>
                    </article>
                    <footer><p>Copyright and links should not dominate the main body.</p></footer>
                  </body>
                </html>
                """);

        assertEquals("article", parsed.pageType());
        assertEquals("Article Title", parsed.mainTitle());
        assertEquals("jsoup-density", parsed.extractorName());
        assertEquals("0.2.0", parsed.extractorVersion());
        assertFalse(parsed.mainText().contains("登录"));
        assertFalse(parsed.mainText().contains("Copyright"));
        assertEquals(4, parsed.mainParagraphs().size());
        assertEquals(0, parsed.mainLinkCount());
        assertEquals(0, parsed.mainLinkTextLength());
    }

    @Test
    void fallsBackToDensityForShortNonArticlePages() {
        BasicTextDocument parsed = parse("""
                <html>
                  <head><title>Short Page</title></head>
                  <body>
                    <main><p>Short but useful page content.</p></main>
                  </body>
                </html>
                """);

        assertEquals("Short but useful page content.", parsed.mainText());
        assertEquals("jsoup-density", parsed.extractorName());
        assertEquals("0.2.0", parsed.extractorVersion());
    }

    private static BasicTextDocument parse(String html) {
        return BasicTextParser.parse(html.getBytes(StandardCharsets.UTF_8));
    }
}
