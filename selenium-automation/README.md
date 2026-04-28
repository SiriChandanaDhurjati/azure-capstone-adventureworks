# Selenium QA Automation Framework

> Java · Selenium WebDriver · TestNG · Page Object Model · Postman/Newman  
> Production-ready test automation framework with data-driven execution and CI pipeline integration.

---

## What This Is

A full-stack QA automation framework covering UI (Selenium) and API (Postman/Newman) test layers. Built around the **Page Object Model (POM)** design pattern for maintainability, with data-driven test execution from external CSV/Excel datasets and Newman CLI integration for headless API regression in CI.

---

## Repository Structure

```
selenium-automation/
├── src/
│   ├── main/java/
│   │   ├── pages/
│   │   │   ├── BasePage.java              # Shared WebDriver helpers
│   │   │   ├── LoginPage.java
│   │   │   ├── DashboardPage.java
│   │   │   └── ProductPage.java
│   │   ├── utils/
│   │   │   ├── DriverManager.java         # Thread-safe WebDriver factory
│   │   │   ├── ExcelUtils.java            # Data-driven test data reader
│   │   │   ├── ConfigReader.java          # Environment config loader
│   │   │   └── WaitUtils.java             # Explicit wait helpers
│   │   └── constants/
│   │       └── AppConstants.java
│   └── test/java/
│       ├── tests/
│       │   ├── LoginTest.java
│       │   ├── ProductSearchTest.java
│       │   └── CheckoutTest.java
│       └── api/
│           └── ApiSmokeTest.java
├── postman/
│   ├── collections/
│   │   └── ecommerce_api.postman_collection.json
│   └── environments/
│       ├── dev.postman_environment.json
│       └── qa.postman_environment.json
├── test-data/
│   ├── login_data.xlsx
│   └── product_search_data.csv
├── config/
│   ├── dev.properties
│   └── qa.properties
├── testng.xml                             # TestNG suite configuration
├── pom.xml                                # Maven dependencies
├── Jenkinsfile                            # CI pipeline
└── README.md
```

---

## Key Design Patterns

### Page Object Model

Each page is a class. Tests never contain locators — all UI interaction is encapsulated:

```java
// src/main/java/pages/LoginPage.java
public class LoginPage extends BasePage {

    @FindBy(id = "username")     private WebElement usernameField;
    @FindBy(id = "password")     private WebElement passwordField;
    @FindBy(id = "login-btn")    private WebElement loginButton;
    @FindBy(css = ".error-msg")  private WebElement errorMessage;

    public LoginPage(WebDriver driver) {
        super(driver);
        PageFactory.initElements(driver, this);
    }

    public DashboardPage loginAs(String username, String password) {
        WaitUtils.waitForClickable(driver, usernameField, 10);
        usernameField.clear();
        usernameField.sendKeys(username);
        passwordField.sendKeys(password);
        loginButton.click();
        return new DashboardPage(driver);
    }

    public String getErrorMessage() {
        WaitUtils.waitForVisibility(driver, errorMessage, 5);
        return errorMessage.getText();
    }
}
```

### Thread-Safe WebDriver Factory

```java
// src/main/java/utils/DriverManager.java
public class DriverManager {

    private static final ThreadLocal<WebDriver> driverPool = new ThreadLocal<>();

    public static WebDriver getDriver() {
        if (driverPool.get() == null) {
            initialise();
        }
        return driverPool.get();
    }

    public static void initialise() {
        String browser = ConfigReader.get("browser");
        WebDriver driver;

        switch (browser.toLowerCase()) {
            case "chrome":
                WebDriverManager.chromedriver().setup();
                ChromeOptions opts = new ChromeOptions();
                opts.addArguments("--headless", "--no-sandbox", "--disable-dev-shm-usage");
                driver = new ChromeDriver(opts);
                break;
            case "firefox":
                WebDriverManager.firefoxdriver().setup();
                driver = new FirefoxDriver();
                break;
            default:
                throw new IllegalArgumentException("Unsupported browser: " + browser);
        }

        driver.manage().timeouts().implicitlyWait(Duration.ofSeconds(10));
        driver.manage().window().maximize();
        driverPool.set(driver);
    }

    public static void quit() {
        if (driverPool.get() != null) {
            driverPool.get().quit();
            driverPool.remove();
        }
    }
}
```

### Data-Driven Tests

```java
// src/test/java/tests/LoginTest.java
public class LoginTest extends BaseTest {

    @DataProvider(name = "loginData")
    public Object[][] getLoginData() {
        return ExcelUtils.readData("test-data/login_data.xlsx", "LoginSheet");
    }

    @Test(dataProvider = "loginData", description = "Validate login with multiple credential sets")
    public void testLogin(String username, String password, String expectedResult) {
        LoginPage loginPage = new LoginPage(driver);
        loginPage.navigateTo(ConfigReader.get("base.url") + "/login");

        if (expectedResult.equals("success")) {
            DashboardPage dashboard = loginPage.loginAs(username, password);
            Assert.assertTrue(dashboard.isLoaded(), "Dashboard should load after valid login");
        } else {
            loginPage.loginAs(username, password);
            Assert.assertEquals(loginPage.getErrorMessage(),
                "Invalid username or password.", "Error message mismatch");
        }
    }
}
```

---

## API Testing — Postman/Newman

```bash
# Run API collection headlessly (CI-ready)
newman run postman/collections/ecommerce_api.postman_collection.json \
  --environment postman/environments/qa.postman_environment.json \
  --reporters cli,junit \
  --reporter-junit-export reports/newman-results.xml

# Data-driven API tests
newman run postman/collections/ecommerce_api.postman_collection.json \
  --iteration-data test-data/product_search_data.csv \
  --environment postman/environments/qa.postman_environment.json
```

### Example API Test (in collection)

```json
{
  "name": "GET /products — validate schema and status",
  "event": [{
    "listen": "test",
    "script": {
      "exec": [
        "pm.test('Status 200', () => pm.response.to.have.status(200));",
        "pm.test('Response time < 500ms', () => pm.expect(pm.response.responseTime).to.be.below(500));",
        "const body = pm.response.json();",
        "pm.test('Has products array', () => pm.expect(body).to.have.property('products'));",
        "pm.test('Each product has required fields', () => {",
        "  body.products.forEach(p => {",
        "    pm.expect(p).to.have.all.keys('id', 'name', 'price', 'category');",
        "  });",
        "});"
      ]
    }
  }]
}
```

---

## CI Integration (Jenkins)

```groovy
// Jenkinsfile
pipeline {
    agent any
    stages {
        stage('UI Tests') {
            steps {
                sh 'mvn clean test -Dbrowser=chrome -Denv=qa -Dsuite=regression'
            }
            post {
                always {
                    publishHTML target: [
                        reportName: 'TestNG Report',
                        reportDir: 'target/surefire-reports',
                        reportFiles: 'index.html'
                    ]
                }
            }
        }
        stage('API Tests') {
            steps {
                sh '''
                    newman run postman/collections/ecommerce_api.postman_collection.json \
                      --environment postman/environments/qa.postman_environment.json \
                      --reporters junit \
                      --reporter-junit-export reports/newman-results.xml
                '''
            }
        }
    }
}
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Java 11 |
| UI Automation | Selenium WebDriver 4.x |
| Test Framework | TestNG |
| Design Pattern | Page Object Model (POM) |
| Data-Driven | Apache POI (Excel), CSV |
| API Testing | Postman, Newman CLI |
| Build | Maven |
| CI | Jenkins / Azure DevOps |
| Reporting | TestNG HTML, Extent Reports |

---

## Author

**Siri Chandana Dhurjati** · [github.com/sirdhurjati](https://github.com/sirdhurjati)
