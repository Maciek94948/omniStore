package com.omnistore.order;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.List;

public record PlaceOrderCommand(@NotEmpty @Size(max = 50) List<@NotNull @Valid Line> items) {
    public record Line(@NotBlank String sku, @Min(1) @Max(100) int quantity) {}
}
