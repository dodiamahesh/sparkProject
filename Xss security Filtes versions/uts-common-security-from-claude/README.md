# XSS Filter: Analysis, Improved Code અને Testing

## 1. હાલનો code કેવી રીતે ચાલે છે
1. `XSSFilter` દરેક request પકડે છે.
2. Multipart હોય તો **કોઈ check વગર** આગળ મોકલે છે.
3. બાકી request ને `XSSRequestWrapper` માં લપેટે છે.
4. Controller body વાંચે ત્યારે `getInputStream()` માં check થાય અને ખોટું લાગે તો exception.

## 2. શું ખોટું છે

| # | સમસ્યા | અસર |
|---|---|---|
| 1 | `sanitizeInput()` input જેમનું તેમ પાછું આપે છે (`Encode` commented છે), અને `getParameterValues()` માં બીજો check નથી | **Query params અને form fields check જ થતા નથી** |
| 2 | Multipart સીધું `chain.doFilter` | Files અને text fields check વગર |
| 3 | `FIELDSTOSKIP` request body માંથી આવે છે | Attacker પોતે check બંધ કરી શકે |
| 4 | Body માં `Content-Disposition: form-data` લખાણ હોય તો skip | Non-JSON request થી bypass |
| 5 | `getReader()` override નથી | તે રસ્તે body check વગર વંચાય |
| 6 | `getInputStream()` બીજી વાર call થાય તો original stream ખાલી હોય | બીજી વાર body ન મળે |
| 7 | `new String(bytes)` / `getBytes()` માં charset નથી | ગુજરાતી text બગડી શકે |
| 8 | `catch` માં `return false` | Error આવે તો request પાસ |
| 9 | Check body વાંચાય ત્યારે જ થાય | Body ન વાંચતા endpoint પર check નહીં |
| 10 | `alert(`, `eval(`, `%s`, SQL words વાળા regex | સાચો data reject |
| 11 | દરેક string માટે ઘણા નવા `RE` objects, JSON ત્રણ વાર parse | Slow |
| 12 | Filter માં body size limit નથી | Memory પર હુમલો શક્ય |

### Commented multipart code કેમ ન ચાલે
- `(MultipartHttpServletRequest) request`: filter સમયે Spring એ multipart resolve કર્યું નથી હોતું, એટલે સામાન્ય રીતે `ClassCastException` આવે.
- `doFilter` `void` છે, એટલે `return false` compile ન થાય.
- ફક્ત content type અને file name check કરવાનો હતો. બંને client બદલી શકે છે.
- API માં `sendRedirect` ની જગ્યાએ 400 આપવો જોઈએ.

## 3. Multipart ન હોવાથી શું થઈ શકે

| ઉદાહરણ | શું થાય | નવો code |
|---|---|---|
| Photo સાથે `comment` field માં `<script>` | DB માં save થઈ બીજા user ના page/email માં ચાલી શકે (Stored XSS) | Text part check, 400 |
| `page.html` કે `.svg` upload | તમારા domain પરથી ખૂલે તો script ચાલે | Allow-list માં નથી, 400 |
| `evil.html` ને `report.pdf` નામ | Extension પર ભરોસો કરો તો છેતરાઓ | પહેલા bytes `%PDF-` check |
| File name `../../app.jsp` | બીજા folder માં write (path traversal) | Name reject; UUID નામથી save |
| CSV cell `=HYPERLINK(...)` | Excel ખોલતાં formula ચાલે | Formula cell reject |
| Macro વાળી xlsx | ખોલનારના computer પર જોખમ | `vbaProject.bin` હોય તો reject |
| ખૂબ મોટી file | Memory/disk ભરાય | Size limit, 413 |

## 4. નવી files

બધું `uts-common-security` નામની **એક library** છે. `[NEW]` / `[CHANGED]` comments થી નવો code highlight કર્યો છે. Java files `src/main/java/com/tcs/uts/security/` માં છે.

| File | Status | કામ |
|---|---|---|
| `XSSFilter.java` | CHANGED | Params, JSON, text, multipart check; 400/413 |
| `XSSRequestWrapper.java` | CHANGED | ફક્ત body cache |
| `RequestInspector.java` | NEW | Text અને nested JSON check |
| `InputThreatDetector.java` | NEW | ઓછા, precompiled patterns |
| `MultipartValidator.java` | NEW | Parts અને file content check |
| `XssProperties.java` | NEW | YAML settings |
| `XssAutoConfiguration.java` | NEW | Filter આપમેળે register |
| `...AutoConfiguration.imports` (`src/main/resources/META-INF/spring/`) | NEW | Spring Boot ને configuration બતાવે |
| `SafeFileStorage.java` | NEW | UUID નામથી save (તમારે call કરવાનું) |
| `MaliciousInputException.java` | NEW | Error અને status |
| `pom.xml`, `XSSFilterTest.java` | NEW | Build અને tests |

### Request flow
```
Request → Spring Security → XSSFilter
   ├─ multipart  → દરેક part: text / JSON / file bytes
   ├─ params     → query + form
   └─ body       → JSON (nested) અથવા text
        ખોટું → 400/413 (controller સુધી જાય જ નહીં)
        સાચું → Controller (data બદલાયા વગર)
```

## 5. બધી microservices માં લગાવવું
1. Project root પાસે `uts-common-security` folder મૂકો. `pom.xml` માં Spring Boot version તમારા project જેટલો રાખો.
2. `mvn clean install` કરો (team માટે company Nexus/Artifactory માં publish કરો).
3. દરેક servlet service ના `pom.xml` માં:
```xml
<dependency>
  <groupId>com.tcs.uts</groupId>
  <artifactId>uts-common-security</artifactId>
  <version>1.0.0</version>
</dependency>
```
4. જૂના `XSSFilter` અને `XSSRequestWrapper` **કાઢી નાખો**, નહીં તો બંને ચાલશે.
5. `application.yml`:
```yaml
uts.security.xss:
  max-body-bytes: 2097152
  allowed-extensions: pdf,png,jpg,jpeg,csv,xlsx,docx
  skip-fields:
    "[POST /reports/template]": htmlBody     # ઉદાહરણ, તમારા endpoint મૂકો
spring.servlet.multipart:
  max-file-size: 5MB
  max-request-size: 10MB
```
6. Upload service માં:
```java
try (InputStream in = file.getInputStream()) {
    String saved = SafeFileStorage.store(in, file.getOriginalFilename(), uploadDir);
}
```

**ધારણા:** Spring Boot 3, Java 17+, Jackson 2. Boot 2 હોય તો `jakarta.*` → `javax.*` અને registration `spring.factories` માં. Boot 4 માટે અલગ ફેરફાર જોઈએ. Spring Cloud Gateway (WebFlux) માં આ filter લાગતો નથી.

## 6. Release પહેલાં ખાસ તપાસો
- Angular જે `fieldsToSkip` મોકલે છે તે હવે **અવગણાય છે**. તે endpoints શોધીને `skip-fields` માં મૂકો, નહીં તો 400 આવશે.
- `skip-fields` માં path exact match થાય છે (`/reports/{id}` જેવા variable path match નહીં થાય).
- Skip કરેલા HTML fields ને service માં OWASP HTML Sanitizer થી sanitize કરો.
- SQL check હવે જૂના કરતાં ઓછો કડક છે. બધી queries `PreparedStatement`/JPA parameters વાપરે છે તે ખાતરી કરો.
- Error હવે `{"error":"..."}` અને 400 છે. Frontend જૂનો error format માનતું હોય તો બદલો.
- `x<y` (space વગર) reject થશે.
- `application/octet-stream` body વાળા endpoints હોય તો text તરીકે check થઈ reject થઈ શકે.
- પહેલા UAT માં deploy કરો.

## 7. શું હજુ cover નથી
- Path variables અને headers
- Excel/Word ની અંદરના cell/text (parse પછી validate કરો)
- PDF ની અંદરનું JavaScript, virus scan (ClamAV ઉમેરો)
- Kafka/queue messages
- Output encoding, Angular binding, CSP, cookie/CSRF
- જૂની `.xls` / `.doc` files allow નથી

## 8. Testing

**Automated:** `mvn test` (`XSSFilterTest.java`).

**curl / Postman:** (તમારા URL અને token મૂકો)
```bash
# 400 આવવો જોઈએ
curl -i -X POST $URL/reports -H "Content-Type: application/json" -d '{"a":"<script>alert(1)</script>"}'
curl -i "$URL/search?q=%3Cscript%3E"
curl -i -X POST $URL/upload --form-string "comment=<img src=x onerror=alert(1)>"
printf '<html></html>' > fake.pdf && curl -i -X POST $URL/upload -F "file=@fake.pdf"

# 200 આવવો જોઈએ
curl -i -X POST $URL/reports -H "Content-Type: application/json" -d "{\"a\":\"O'Brien retrieval(2022)\"}"
curl -i -X POST $URL/upload -F "file=@real.pdf"
```

**Manual checklist**
- [ ] Filter ખરેખર ચાલે છે (પહેલો test 400 આપે)
- [ ] Angular ના બધા forms અને uploads પહેલાની જેમ ચાલે
- [ ] Upload થયેલી file ખૂલે અને બગડી ન હોય
- [ ] 5MB થી મોટી file પર 413
- [ ] Log માં user નો data છપાતો નથી
