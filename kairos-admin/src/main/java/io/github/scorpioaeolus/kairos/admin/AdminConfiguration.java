package io.github.scorpioaeolus.kairos.admin;

import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.*;

@Configuration
public class AdminConfiguration {
  @Bean
  public AdminService adminService(
      DataSource ds,
      @Value("${kairos.admin.master-key}") String key,
      @Value("${kairos.admin.session-hours:8}") long hours) {
    return new AdminService(ds, key, hours);
  }

  @Bean
  public FilterRegistrationBean<AdminFilter> adminFilter(AdminService s) {
    var b = new FilterRegistrationBean<>(new AdminFilter(s));
    b.addUrlPatterns("/admin/api/*");
    b.setOrder(-100);
    return b;
  }
}
