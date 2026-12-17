package io.github.zzr20.realtimewarehouse.dws.util;

import org.wltea.analyzer.core.IKSegmenter;
import org.wltea.analyzer.core.Lexeme;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;

public class keywordUtil {
    public static List<String> analysis(String text){
        List<String> list = new ArrayList<String>();
        StringReader reader = new StringReader(text);
        IKSegmenter ik = new IKSegmenter(reader,false);
        try {
            Lexeme lexeme = null;
            while ((lexeme = ik.next()) != null) {
                String lexemeText = lexeme.getLexemeText();
                list.add(lexemeText);

            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return list;
    }
    public static void main(String[] args) {

    }
}
