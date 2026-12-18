package io.github.scorpioaeolus.kairos.server;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class AdminPageController {
  @GetMapping({"/admin", "/admin/"})
  public String index() {
    return "redirect:/admin/index.html";
  }
}
