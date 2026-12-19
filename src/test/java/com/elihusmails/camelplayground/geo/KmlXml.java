package com.elihusmails.camelplayground.geo;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import javax.xml.parsers.DocumentBuilderFactory;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/** Reads KML back as XML in tests, so they check the document, not its text. */
public final class KmlXml {

    public static final String KML_NS = "http://www.opengis.net/kml/2.2";

    private KmlXml() {
    }

    /** Parses the document; fails the test if it is not well-formed XML. */
    public static Document parse(String xml) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        return factory.newDocumentBuilder().parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    }

    /** Every KML element with this name, in document order. */
    public static List<Element> elements(Node within, String name) {
        NodeList nodes = within instanceof Document d
            ? d.getElementsByTagNameNS(KML_NS, name)
            : ((Element) within).getElementsByTagNameNS(KML_NS, name);
        List<Element> elements = new ArrayList<>();
        for (int i = 0; i < nodes.getLength(); i++) {
            elements.add((Element) nodes.item(i));
        }
        return elements;
    }

    /** The text of the first element with this name. */
    public static String text(Node within, String name) {
        List<Element> found = elements(within, name);
        return found.isEmpty() ? null : found.getFirst().getTextContent();
    }

    /** The text of each {@code child} element directly inside each {@code parent} element. */
    public static List<String> texts(Node within, String parent, String child) {
        List<String> texts = new ArrayList<>();
        for (Element p : elements(within, parent)) {
            for (Node n = p.getFirstChild(); n != null; n = n.getNextSibling()) {
                if (n instanceof Element e && e.getLocalName().equals(child)) {
                    texts.add(e.getTextContent());
                }
            }
        }
        return texts;
    }
}
