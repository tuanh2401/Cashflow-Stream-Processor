package com.example.baseservice.aspect;
import com.example.baseservice.annotation.CheckIdempotent;
import com.example.baseservice.aspect.IdempotencyAspect;
import org.aspectj.lang.ProceedingJoinPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IdempotencyAspectTest {

    @Mock
    private ProceedingJoinPoint joinPoint;

    @Mock
    private CheckIdempotent checkIdempotent;

    @Test
    void testDuplicateTransaction_ShouldBeBlocked() throws Throwable {
        IdempotencyAspect aspect = new IdempotencyAspect();
        String mockEvent = "TransactionEvent[transactionId=TXN_001, amount=1000]";

        when(joinPoint.getArgs()).thenReturn(new Object[]{mockEvent});
        when(joinPoint.proceed()).thenReturn("OK");

        // Lần 1: Giao dịch mới -> Cho phép chạy qua
        Object firstResult = aspect.handleIdempotency(joinPoint, checkIdempotent);
        assertEquals("OK", firstResult);

        // Lần 2: Trùng hệt giao dịch -> Phải bị chặn (trả về null)
        Object secondResult = aspect.handleIdempotency(joinPoint, checkIdempotent);
        assertNull(secondResult);

        // Xác nhận joinPoint.proceed() chỉ được gọi ĐÚNG 1 LẦN duy nhất
        verify(joinPoint, times(1)).proceed();
    }
}