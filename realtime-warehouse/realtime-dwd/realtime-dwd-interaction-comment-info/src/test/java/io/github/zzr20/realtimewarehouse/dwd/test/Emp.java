package io.github.zzr20.realtimewarehouse.dwd.test;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Emp {
    Integer empno;
    String ename;
    Integer deptno;
    Long ts;

}
