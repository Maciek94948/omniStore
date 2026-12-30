package com.omnistore.order;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderView(UUID id, String status, BigDecimal total) {}
